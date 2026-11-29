package sink

import (
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The schemas of the simulated source's table, public.notes, under the IDs
// its messages name.
const (
	notesKeyID   = 1
	notesValueID = 2
)

var (
	notesKey   = avro.MustParse(`{"type": "record", "name": "Key", "namespace": "app.public.notes", "fields": [{"name": "id", "type": "long"}]}`)
	notesValue = avro.MustParse(`{"type": "record", "name": "Envelope", "namespace": "app.public.notes", "fields": [
		{"name": "before", "type": ["null", {"type": "record", "name": "Value", "fields": [
			{"name": "id", "type": "long"}, {"name": "note", "type": ["null", "string"], "default": null}]}], "default": null},
		{"name": "after", "type": ["null", "Value"], "default": null},
		{"name": "source", "type": {"type": "record", "name": "Source", "namespace": "io.debezium.connector.postgresql", "fields": [{"name": "ts_ms", "type": "long"}]}},
		{"name": "op", "type": "string"}]}`)
)

// The simulated source's messages, as Debezium writes them.
type (
	noteKey struct {
		ID int64 `avro:"id"`
	}
	noteRow struct {
		ID   int64   `avro:"id"`
		Note *string `avro:"note"`
	}
	noteSource struct {
		TsMs int64 `avro:"ts_ms"`
	}
	noteEnvelope struct {
		Before *noteRow   `avro:"before"`
		After  *noteRow   `avro:"after"`
		Source noteSource `avro:"source"`
		Op     string     `avro:"op"`
	}
)

// notesTopic is the simulated source's topic.
const notesTopic = "app.public.notes"

// source is a Postgres table and its Debezium connector, which writes each
// poll's changes to the table's topic in a transaction, as Connect does with
// exactly-once support, and holds the table's rows.
type source struct {
	t        *testing.T
	cluster  *kfake.Cluster
	producer *kgo.Client
	rows     map[int64]*string
	// seen is every key the table ever held.
	seen map[int64]bool
	// sent is every message written, to deliver again.
	sent []*kgo.Record
	at   time.Time
}

func newSource(t *testing.T) *source {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, notesTopic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.TransactionalID("connect-app"), kgo.DefaultProduceTopic(notesTopic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	return &source{
		t: t, cluster: cluster, producer: producer, rows: map[int64]*string{}, seen: map[int64]bool{},
		at: time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC),
	}
}

// kafka are the options of clients of the source's cluster.
func (s *source) kafka() []kgo.Opt { return []kgo.Opt{kgo.SeedBrokers(s.cluster.ListenAddrs()...)} }

// registry serves the table's schemas.
func (s *source) registry() schemas {
	return schemas{notesKeyID: notesKey, notesValueID: notesValue}
}

// change is a change to the source's table: a snapshot's row, an insert,
// an update or a delete of a key, or a truncate.
type change struct {
	op   Op
	id   int64
	note string
}

func read(id int64, note string) change   { return change{op: OpRead, id: id, note: note} }
func insert(id int64, note string) change { return change{op: OpCreate, id: id, note: note} }
func update(id int64, note string) change { return change{op: OpUpdate, id: id, note: note} }
func remove(id int64) change              { return change{op: OpDelete, id: id} }
func truncate() change                    { return change{op: OpTruncate} }

// poll applies changes to the table and writes them in one transaction.
func (s *source) poll(changes ...change) {
	s.t.Helper()
	var records []*kgo.Record
	for _, c := range changes {
		s.at = s.at.Add(time.Second)
		envelope := noteEnvelope{Source: noteSource{TsMs: s.at.UnixMilli()}, Op: string(c.op)}
		var key []byte
		switch c.op {
		case OpTruncate:
			clear(s.rows)
		case OpDelete:
			envelope.Before = &noteRow{ID: c.id, Note: s.rows[c.id]}
			delete(s.rows, c.id)
		default:
			note := c.note
			if before, ok := s.rows[c.id]; ok && c.op == OpUpdate {
				envelope.Before = &noteRow{ID: c.id, Note: before}
			}
			envelope.After = &noteRow{ID: c.id, Note: &note}
			s.rows[c.id], s.seen[c.id] = &note, true
		}
		if c.op != OpTruncate {
			key = encode(s.t, notesKeyID, notesKey, noteKey{ID: c.id})
		}
		records = append(records, &kgo.Record{Key: key, Value: encode(s.t, notesValueID, notesValue, envelope)})
		if c.op == OpDelete {
			// The tombstone after a delete, for compaction.
			records = append(records, &kgo.Record{Key: key})
		}
	}
	s.write(records)
	s.sent = append(s.sent, records...)
}

// deliverAgain writes the last n messages again, as Debezium does after a
// restart, from the last position Connect flushed.
func (s *source) deliverAgain(n int) {
	s.t.Helper()
	var records []*kgo.Record
	for _, r := range s.sent[len(s.sent)-n:] {
		records = append(records, &kgo.Record{Key: r.Key, Value: r.Value})
	}
	s.write(records)
}

func (s *source) write(records []*kgo.Record) {
	s.t.Helper()
	ctx := s.t.Context()
	if err := s.producer.BeginTransaction(); err != nil {
		s.t.Fatal(err)
	}
	if err := s.producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
		s.t.Fatal(err)
	}
	if err := s.producer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		s.t.Fatal(err)
	}
}

// writeRaw writes a message that is not Debezium's.
func (s *source) writeRaw(value []byte) {
	s.t.Helper()
	s.write([]*kgo.Record{{Key: value, Value: value}})
}

// abort writes changes in a transaction it aborts, which never happened.
func (s *source) abort(changes ...change) {
	s.t.Helper()
	ctx := s.t.Context()
	if err := s.producer.BeginTransaction(); err != nil {
		s.t.Fatal(err)
	}
	for _, c := range changes {
		note := c.note
		value := encode(s.t, notesValueID, notesValue, noteEnvelope{After: &noteRow{ID: c.id, Note: &note}, Source: noteSource{TsMs: s.at.UnixMilli()}, Op: string(c.op)})
		if err := s.producer.ProduceSync(ctx, &kgo.Record{Key: encode(s.t, notesKeyID, notesKey, noteKey{ID: c.id}), Value: value}).FirstErr(); err != nil {
			s.t.Fatal(err)
		}
	}
	if err := s.producer.EndTransaction(ctx, kgo.TryAbort); err != nil {
		s.t.Fatal(err)
	}
}

// dropFirst drops the topic's messages before offset, as its retention
// would.
func (s *source) dropFirst(offset int64) {
	s.t.Helper()
	admin := kadm.NewClient(s.producer)
	var offsets kadm.Offsets
	offsets.Add(kadm.Offset{Topic: notesTopic, Partition: 0, At: offset, LeaderEpoch: -1})
	responses, err := admin.DeleteRecords(s.t.Context(), offsets)
	if err == nil {
		err = responses.Error()
	}
	if err != nil {
		s.t.Fatal(err)
	}
}

// remake deletes the topic and makes it again, as when the table is
// removed from the source and added back.
func (s *source) remake() {
	s.t.Helper()
	admin := kadm.NewClient(s.producer)
	if _, err := admin.DeleteTopic(s.t.Context(), notesTopic); err != nil {
		s.t.Fatal(err)
	}
	if _, err := admin.CreateTopic(s.t.Context(), 1, 1, nil, notesTopic); err != nil {
		s.t.Fatal(err)
	}
	clear(s.rows)
}

// want is the warehouse table the source's rows make, as landed writes it:
// every key the table ever held, with its note while the table holds it,
// or deleted.
func (s *source) want() string {
	var lines []string
	for _, id := range slices.Sorted(maps.Keys(s.seen)) {
		if note, ok := s.rows[id]; ok {
			lines = append(lines, fmt.Sprintf("%d %s", id, *note))
		} else {
			lines = append(lines, fmt.Sprintf("%d deleted", id))
		}
	}
	return strings.Join(lines, "\n")
}

// encode writes a value in Confluent's wire format.
func encode(t *testing.T, id uint32, schema avro.Schema, value any) []byte {
	t.Helper()
	data, err := avro.Marshal(schema, value)
	if err != nil {
		t.Fatal(err)
	}
	prefix := make([]byte, 5)
	binary.BigEndian.PutUint32(prefix[1:], id)
	return append(prefix, data...)
}
