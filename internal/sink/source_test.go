package sink

import (
	"context"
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
		{"name": "source", "type": {"type": "record", "name": "Source", "namespace": "io.debezium.connector.postgresql", "fields": [
			{"name": "ts_ms", "type": "long"}, {"name": "txId", "type": ["null", "long"], "default": null}]}},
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
		TsMs int64  `avro:"ts_ms"`
		TxID *int64 `avro:"txId"`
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
// exactly-once support, and holds the table's rows. Its topic has one
// partition, as a Postgres source's has, or several, as a custom source's
// may, each key in the partition of its ID modulo their number.
type source struct {
	t          *testing.T
	cluster    *kfake.Cluster
	producer   *kgo.Client
	partitions int
	// moved are the keys a writer hashing keys unlike the others sends to
	// another partition.
	moved map[int64]int32
	rows  map[int64]*string
	// seen is every key the table ever held.
	seen map[int64]bool
	// sent is every message written, to deliver again, with its change.
	sent        []*kgo.Record
	sentChanges []*change
	// log is every change committed to the topic, where it is.
	log []logged
	at  time.Time
	// xid is the last transaction's, as each poll's changes are one's.
	xid int64
}

// logged is a change the topic holds, nil for a message that is not one.
type logged struct {
	partition int32
	offset    int64
	change    *change
}

func newSource(t *testing.T) *source { return newSourceOf(t, 1) }

// newSourceOf is a source whose topic has partitions.
func newSourceOf(t *testing.T, partitions int) *source {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(int32(partitions), notesTopic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	s := &source{
		t: t, cluster: cluster, partitions: partitions, moved: map[int64]int32{},
		rows: map[int64]*string{}, seen: map[int64]bool{}, at: time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC),
	}
	s.connect()
	return s
}

// connect makes the source's producer anew, which knows the topic as it
// then is: its ID and its partitions.
func (s *source) connect() {
	s.t.Helper()
	if s.producer != nil {
		s.producer.Close()
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(s.cluster.ListenAddrs()...), kgo.TransactionalID("connect-app"), kgo.DefaultProduceTopic(notesTopic),
		kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(producer.Close)
	s.producer = producer
}

// partitionOf is the partition a key's changes go to; a truncate, which has
// no key, goes to the first.
func (s *source) partitionOf(c change) int32 {
	if c.op == OpTruncate {
		return 0
	}
	if p, ok := s.moved[c.id]; ok {
		return p
	}
	return int32(c.id % int64(s.partitions))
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
	// unsent says Postgres did not send the note again with the update, which
	// left it as it was.
	unsent bool
}

func read(id int64, note string) change   { return change{op: OpRead, id: id, note: note} }
func insert(id int64, note string) change { return change{op: OpCreate, id: id, note: note} }
func update(id int64, note string) change { return change{op: OpUpdate, id: id, note: note} }
func updateBeside(id int64) change        { return change{op: OpUpdate, id: id, unsent: true} }
func remove(id int64) change              { return change{op: OpDelete, id: id} }
func truncate() change                    { return change{op: OpTruncate} }

// context outlives the test's own, which ends before its cleanups, when an
// engine that they stop may still use the source.
func (s *source) context() context.Context { return context.WithoutCancel(s.t.Context()) }

// poll applies changes to the table and writes them in one transaction.
func (s *source) poll(changes ...change) {
	s.t.Helper()
	var records []*kgo.Record
	var logs []*change
	s.xid++
	xid := s.xid
	for _, c := range changes {
		s.at = s.at.Add(time.Second)
		envelope := noteEnvelope{Source: noteSource{TsMs: s.at.UnixMilli()}, Op: string(c.op)}
		if c.op != OpRead {
			envelope.Source.TxID = &xid
		}
		var key []byte
		var headers []kgo.RecordHeader
		switch {
		case c.unsent:
			envelope.After = &noteRow{ID: c.id}
			headers = []kgo.RecordHeader{{Key: unavailableHeader, Value: []byte(`["note"]`)}}
		case c.op == OpTruncate:
			clear(s.rows)
		case c.op == OpDelete:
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
		partition := s.partitionOf(c)
		records, logs = append(records, &kgo.Record{Key: key, Value: encode(s.t, notesValueID, notesValue, envelope), Headers: headers, Partition: partition}), append(logs, &c)
		if c.op == OpDelete {
			// The tombstone after a delete, for compaction.
			records, logs = append(records, &kgo.Record{Key: key, Partition: partition}), append(logs, nil)
		}
	}
	s.write(records)
	s.sent, s.sentChanges = append(s.sent, records...), append(s.sentChanges, logs...)
	s.logged(records, logs)
}

// logged logs the changes of records written, by record, nil for none.
func (s *source) logged(records []*kgo.Record, changes []*change) {
	for i, r := range records {
		s.log = append(s.log, logged{partition: r.Partition, offset: r.Offset, change: changes[i]})
	}
}

// deliverAgain writes the last n messages again, as Debezium does after a
// restart, from the last position Connect flushed.
func (s *source) deliverAgain(n int) {
	s.t.Helper()
	var records []*kgo.Record
	for _, r := range s.sent[len(s.sent)-n:] {
		records = append(records, &kgo.Record{Key: r.Key, Value: r.Value, Headers: r.Headers, Partition: r.Partition})
	}
	s.write(records)
	s.logged(records, s.sentChanges[len(s.sentChanges)-n:])
}

func (s *source) write(records []*kgo.Record) {
	s.t.Helper()
	ctx := s.context()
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
func (s *source) writeRaw(value []byte) { s.writeRawTo(0, value) }

// writeRawTo writes a message that is not Debezium's to a partition.
func (s *source) writeRawTo(partition int32, value []byte) {
	s.t.Helper()
	records := []*kgo.Record{{Key: value, Value: value, Partition: partition}}
	s.write(records)
	s.logged(records, []*change{nil})
}

// abort writes changes in a transaction it aborts, which never happened.
func (s *source) abort(changes ...change) {
	s.t.Helper()
	ctx := s.context()
	if err := s.producer.BeginTransaction(); err != nil {
		s.t.Fatal(err)
	}
	for _, c := range changes {
		note := c.note
		value := encode(s.t, notesValueID, notesValue, noteEnvelope{After: &noteRow{ID: c.id, Note: &note}, Source: noteSource{TsMs: s.at.UnixMilli()}, Op: string(c.op)})
		if err := s.producer.ProduceSync(ctx, &kgo.Record{Key: encode(s.t, notesKeyID, notesKey, noteKey{ID: c.id}), Value: value, Partition: s.partitionOf(c)}).FirstErr(); err != nil {
			s.t.Fatal(err)
		}
	}
	if err := s.producer.EndTransaction(ctx, kgo.TryAbort); err != nil {
		s.t.Fatal(err)
	}
}

// dropFirst drops the topic's messages before offset, as its retention
// would.
func (s *source) dropFirst(offset int64) { s.dropFirstOf(0, offset) }

// dropFirstOf drops a partition's messages before offset.
func (s *source) dropFirstOf(partition int32, offset int64) {
	s.t.Helper()
	admin := kadm.NewClient(s.producer)
	var offsets kadm.Offsets
	offsets.Add(kadm.Offset{Topic: notesTopic, Partition: partition, At: offset, LeaderEpoch: -1})
	responses, err := admin.DeleteRecords(s.context(), offsets)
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
	if _, err := admin.DeleteTopic(s.context(), notesTopic); err != nil {
		s.t.Fatal(err)
	}
	if _, err := admin.CreateTopic(s.context(), int32(s.partitions), 1, nil, notesTopic); err != nil {
		s.t.Fatal(err)
	}
	clear(s.rows)
	s.log = nil
	s.connect()
}

// addPartitions adds partitions to the topic, which moves keys.
func (s *source) addPartitions(n int) {
	s.t.Helper()
	responses, err := kadm.NewClient(s.producer).CreatePartitions(s.context(), n, notesTopic)
	if err == nil {
		err = responses.Error()
	}
	if err != nil {
		s.t.Fatal(err)
	}
	s.partitions += n
	s.connect()
}

// wantBelow is the warehouse table the topic's changes before a position
// make, partition by partition, as landed writes it: what a table whose
// merges got there must hold, no more and no less.
func (s *source) wantBelow(position Position) string {
	rows, seen := map[int64]*string{}, map[int64]bool{}
	for _, l := range s.log {
		if l.change == nil || int(l.partition) >= len(position.Partitions) || l.offset >= position.Partitions[l.partition].Next {
			continue
		}
		switch c := l.change; c.op {
		case OpTruncate:
			clear(rows)
		case OpDelete:
			delete(rows, c.id)
		default:
			note := c.note
			rows[c.id], seen[c.id] = &note, true
		}
	}
	var lines []string
	for _, id := range slices.Sorted(maps.Keys(seen)) {
		if note, ok := rows[id]; ok {
			lines = append(lines, fmt.Sprintf("%d %s", id, *note))
		} else {
			lines = append(lines, fmt.Sprintf("%d deleted", id))
		}
	}
	return strings.Join(lines, "\n")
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
