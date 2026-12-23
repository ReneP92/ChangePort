package sink

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// positionOf is a warehouse table's position, as Snowflake has it.
func positionOf(t *testing.T, db *sql.DB, warehouseTable string) Position {
	t.Helper()
	position, _, err := openSession(t, db).Position(t.Context(), warehouseTable)
	if err != nil {
		t.Fatal(err)
	}
	return position
}

// landsAsItsPosition checks that the warehouse table holds the changes
// before its position in each partition, no more and no less: a batch and
// the positions it moved commit together, or neither does.
func landsAsItsPosition(t *testing.T, s *source, db *sql.DB) {
	t.Helper()
	position := positionOf(t, db, "NOTES")
	if got, want := landed(t, db), s.wantBelow(position); got != want {
		t.Errorf("at %+v, landed\n%s\nwant\n%s", position.nexts(), got, want)
	}
}

// ends are the ends of what the source committed, by partition.
func ends(t *testing.T, s *source) []int64 {
	t.Helper()
	listed, err := kadm.NewClient(s.producer).ListCommittedOffsets(t.Context(), notesTopic)
	if err != nil {
		t.Fatal(err)
	}
	ends := make([]int64, s.partitions)
	for p := range ends {
		offset, _ := listed.Lookup(notesTopic, int32(p))
		ends[p] = offset.Offset
	}
	return ends
}

// committedAll are the destination's consumer group's offsets, by
// partition.
func committedAll(t *testing.T, s *source) []int64 {
	t.Helper()
	offsets, err := kadm.NewClient(s.producer).FetchOffsets(t.Context(), Group("notes"))
	if err != nil {
		t.Fatal(err)
	}
	committed := make([]int64, s.partitions)
	for p := range committed {
		offset, _ := offsets.Lookup(notesTopic, int32(p))
		committed[p] = offset.At
	}
	return committed
}

// offsetsRows are a table's or a copy's rows of the offsets table, by
// partition, with where each started.
func offsetsRows(t *testing.T, db *sql.DB, name string) string {
	t.Helper()
	return query(t, db, "SELECT PARTITION, NEXT_OFFSET, RESYNC_FROM FROM "+snowflake.Identifier(testNames.Offsets)+" WHERE TABLE_NAME = ? ORDER BY PARTITION", name)
}

// movedAt is the status of a table stopped by the change at at, of a key
// that moved partitions.
func movedAt(at string) string {
	return "A key moved to another partition of the source's topic app.public.notes, at " + at + ": its writers must hash keys alike, as Java's clients and franz-go do with murmur2, and librdkafka's with the partitioner murmur2_random. Once they do, resync the table."
}

func TestEveryPartitionLandsExactlyOnce(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	r := &reports{}
	e, d := newEngine(s, r), notesDestination(account)

	s.poll(read(1, "a"), read(2, "b"), read(3, "c"), read(4, "d"), read(5, "e"), read(6, "f"), read(7, "g"))
	s.poll(update(1, "a2"), remove(2), insert(10, "j"), update(5, "e2"))
	s.abort(insert(8, "never"), update(4, "never"))
	s.poll(update(3, "c2"), update(3, "c3"), insert(12, "l"), remove(12))
	catchUp(t, e, db, d)
	if got, want := landed(t, db), s.want(); got != want {
		t.Fatalf("landed\n%s\nwant\n%s", got, want)
	}
	if last := r.latest(); last.State != v1alpha1.TableMerging || last.Message != "" {
		t.Errorf("after merging: %+v", last)
	}
	if got, want := positionOf(t, db, "NOTES").nexts(), ends(t, s); !slices.Equal(got, want) {
		t.Errorf("the positions are %v, want the partitions' ends %v", got, want)
	}
	if got, want := committedAll(t, s), ends(t, s); !slices.Equal(got, want) {
		t.Errorf("the group's offsets are %v, want the partitions' ends %v", got, want)
	}
	if got, want := query(t, db, "SELECT ID, "+columnPartition+" FROM NOTES ORDER BY ID"), "1 1\n2 2\n3 0\n4 1\n5 2\n6 0\n7 1\n10 1\n12 0"; got != want {
		t.Errorf("the rows' partitions\n%s\nwant\n%s", got, want)
	}

	// Delivered again, and on, each partition lands its changes once.
	s.deliverAgain(4)
	s.poll(update(4, "d2"), update(6, "f2"))
	catchUp(t, e, db, d)
	if got, want := landed(t, db), s.want(); got != want {
		t.Fatalf("delivered again, landed\n%s\nwant\n%s", got, want)
	}
}

func TestASinkKilledBetweenAnyTwoStepsLandsEveryPartitionTheSame(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	d := notesDestination(account)
	s.poll(read(1, "a"), read(2, "b"), read(3, "c"), read(4, "d"), read(5, "e"), read(6, "f"))
	s.poll(update(1, "a2"), remove(2), insert(7, "g"), update(6, "f2"))
	s.poll(insert(8, "h"), update(3, "c2"), remove(7), insert(9, "i"))

	var steps []string
	for kill := 1; ; kill++ {
		e := newEngine(s, &reports{})
		n := 0
		e.step = func(name string) error {
			n++
			if n == kill {
				steps = append(steps, name)
				return errKilled
			}
			return nil
		}
		catchUp(t, e, db, d)
		if kill > 1 {
			landsAsItsPosition(t, s, db)
		}
		if n < kill {
			break
		}
	}
	if got, want := landed(t, db), s.want(); got != want {
		t.Errorf("landed\n%s\nwant\n%s", got, want)
	}
	for _, step := range []string{"evolved", "loaded", "merged", "copied", "reported"} {
		if !strings.Contains(strings.Join(steps, " "), step) {
			t.Errorf("no sink was killed after %s: %v", step, steps)
		}
	}
}

func TestTwoSinksAtOnceLandEveryPartitionTheSame(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	d := notesDestination(account)
	other := snowflake.Open(account)
	t.Cleanup(func() { _ = other.Close() })
	for round := range 3 {
		base := int64(round * 10)
		s.poll(insert(base+1, "a"), insert(base+2, "b"), update(1, "a"+string(rune('0'+round))), remove(base+2))
		s.poll(insert(base+3, "c"), update(base+3, "c2"), insert(base+4, "d"))
		loaded := newBarrier(2)
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, sinkDB := range []*sql.DB{db, other} {
			e := newEngine(s, &reports{})
			e.step = func(name string) error {
				if name == "loaded" {
					loaded.wait()
				}
				return nil
			}
			wg.Go(func() { errs[i] = e.CatchUp(t.Context(), sinkDB, d) })
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
		if got, want := landed(t, db), s.want(); got != want {
			t.Fatalf("round %d landed\n%s\nwant\n%s", round, got, want)
		}
	}
}

// A change the sink cannot read, amid a batch of every partition, lands
// the changes before it, each partition resuming at its first change after.
func TestAChangeItCannotReadLandsEachPartitionsChangesBefore(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"), insert(4, "d"), insert(5, "e"), insert(6, "f"))
	s.writeRawTo(1, []byte(`{"id": 7}`))
	s.poll(insert(9, "i"), update(5, "e2"), insert(10, "j"))
	r := &reports{}
	e := newEngine(s, r)
	e.BatchChanges = 100
	catchUp(t, e, db, notesDestination(account))
	if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != "Not Avro in Confluent's wire format." {
		t.Errorf("%+v", last)
	}
	landsAsItsPosition(t, s, db)
	if got := landed(t, db); !strings.Contains(got, "1 a") || !strings.Contains(got, "4 d") || strings.Contains(got, "10 j") {
		t.Errorf("landed\n%s\nwant partition 1's changes before the message, and none after", got)
	}
}

func TestAKeyMovedToAnotherPartitionStopsTheTable(t *testing.T) {
	t.Parallel()

	t.Run("in one batch", func(t *testing.T) {
		t.Parallel()
		db, account := testAccount(t)
		d := notesDestination(account)
		s := newSourceOf(t, 3)
		s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
		s.moved[1] = 2
		s.poll(update(1, "moved"), insert(6, "f"))
		r := &reports{}
		e := newEngine(s, r)
		e.BatchChanges = 100
		catchUp(t, e, db, d)
		if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != movedAt("partition 2, offset 2") {
			t.Errorf("%+v", last)
		}
		landsAsItsPosition(t, s, db)
		if got := landed(t, db); strings.Contains(got, "moved") {
			t.Errorf("the moved key's change landed\n%s", got)
		}
	})

	t.Run("against the table", func(t *testing.T) {
		t.Parallel()
		db, account := testAccount(t)
		d := notesDestination(account)
		s := newSourceOf(t, 3)
		s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
		catchUp(t, newEngine(s, &reports{}), db, d)
		s.moved[1] = 2
		s.poll(insert(5, "e"), update(1, "moved"), insert(6, "f"), update(3, "c2"))
		r := &reports{}
		e := newEngine(s, r)
		e.BatchChanges = 100
		catchUp(t, e, db, d)
		if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != movedAt("partition 2, offset 3") {
			t.Errorf("%+v", last)
		}
		landsAsItsPosition(t, s, db)
		got := landed(t, db)
		if !strings.Contains(got, "1 a") || !strings.Contains(got, "5 e") {
			t.Errorf("landed\n%s\nwant the moved key as it was, and the change before it in its new partition", got)
		}
		// It stays stopped: the same change stops it again.
		catchUp(t, e, db, d)
		if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != movedAt("partition 2, offset 3") {
			t.Errorf("caught up again: %+v", last)
		}
	})
}

func TestAddingPartitionsStopsTheTable(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	d := notesDestination(account)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
	catchUp(t, newEngine(s, &reports{}), db, d)
	s.addPartitions(1)
	s.poll(insert(5, "e"))
	r := &reports{}
	catchUp(t, newEngine(s, r), db, d)
	want := "The source's topic app.public.notes has 4 partitions, and had 3 when the table started, so a key's changes may be in more than one: resync the table."
	if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != want {
		t.Errorf("%+v", last)
	}
}

// A partition without changes, one whose retention dropped every change
// once the table had merged them, and one of only an aborted transaction
// all keep up.
func TestEmptyPartitionsKeepUp(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	r := &reports{}
	e, d := newEngine(s, r), notesDestination(account)
	merging := func(when string) {
		t.Helper()
		catchUp(t, e, db, d)
		if last := r.latest(); last.State != v1alpha1.TableMerging || last.Message != "" {
			t.Errorf("%s: %+v", when, last)
		}
		if got, want := positionOf(t, db, "NOTES").nexts(), ends(t, s); !slices.Equal(got, want) {
			t.Errorf("%s: the positions are %v, want the partitions' ends %v", when, got, want)
		}
	}

	s.poll(insert(3, "c"), insert(6, "f"))
	merging("only partition 0 has changes")

	s.poll(insert(1, "a"))
	merging("partition 1 has a change")
	s.dropFirstOf(1, ends(t, s)[1])
	merging("partition 1's retention dropped it")

	s.abort(insert(2, "never"))
	merging("partition 2 has an aborted transaction")
	s.dropFirstOf(2, ends(t, s)[2])
	s.poll(insert(9, "i"))
	merging("partition 2's retention dropped it")
	if got, want := landed(t, db), s.want(); got != want {
		t.Errorf("landed\n%s\nwant\n%s", got, want)
	}
}

func TestATruncateInATopicOfSeveralPartitionsStopsTheTable(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	s.poll(insert(3, "c"), insert(1, "a"))
	s.poll(truncate())
	r := &reports{}
	catchUp(t, newEngine(s, r), db, notesDestination(account))
	want := "The change at partition 0, offset 2 truncates the table, which a topic of several partitions cannot order against the changes in its other partitions: resync the table."
	if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != want {
		t.Errorf("%+v", last)
	}
	landsAsItsPosition(t, s, db)
	if got := landed(t, db); !strings.Contains(got, "3 c") {
		t.Errorf("landed\n%s\nwant the change before the truncate in its partition", got)
	}
}

// A warehouse table made before tables had their partition column gains
// it, its rows in the one partition of the topics then, even when a
// truncate comes first.
func TestAnOlderWarehouseTableGainsItsPartitionColumn(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	d := notesDestination(account)
	s.poll(insert(1, "a"), insert(2, "b"))
	catchUp(t, newEngine(s, &reports{}), db, d)
	exec(t, db, "ALTER TABLE NOTES DROP COLUMN "+columnPartition)

	s.poll(truncate(), insert(3, "c"), update(1, "a2"))
	r := &reports{}
	catchUp(t, newEngine(s, r), db, d)
	if got, want := landed(t, db), s.want(); got != want || r.latest().State != v1alpha1.TableMerging {
		t.Errorf("%+v, landed\n%s\nwant\n%s", r.latest(), got, want)
	}
	if got := query(t, db, "SELECT COUNT(*) FROM NOTES WHERE "+columnPartition+" <> 0"); got != "0" {
		t.Errorf("%s rows of another partition", got)
	}
	if got := query(t, db, "SELECT IS_NULLABLE, COLUMN_DEFAULT FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = 'NOTES' AND COLUMN_NAME = ?", columnPartition); got != "NO 0" {
		t.Errorf("the column is %s, want not nullable, by default 0", got)
	}
}

// notesValueV2 is the simulated source's next version of its table's
// schema, with a column TAG.
const notesValueV2ID = 3

var notesValueV2 = avro.MustParse(`{"type": "record", "name": "Envelope", "namespace": "app.public.notes", "fields": [
	{"name": "before", "type": ["null", {"type": "record", "name": "Value", "fields": [
		{"name": "id", "type": "long"}, {"name": "note", "type": ["null", "string"], "default": null},
		{"name": "tag", "type": ["null", "string"], "default": null}]}], "default": null},
	{"name": "after", "type": ["null", "Value"], "default": null},
	{"name": "source", "type": {"type": "record", "name": "Source", "namespace": "io.debezium.connector.postgresql", "fields": [{"name": "ts_ms", "type": "long"}]}},
	{"name": "op", "type": "string"}]}`)

type noteRowV2 struct {
	ID   int64   `avro:"id"`
	Note *string `avro:"note"`
	Tag  *string `avro:"tag"`
}

type noteEnvelopeV2 struct {
	Before *noteRowV2 `avro:"before"`
	After  *noteRowV2 `avro:"after"`
	Source noteSource `avro:"source"`
	Op     string     `avro:"op"`
}

// insertV2 inserts a row with the next version of the table's schema.
func (s *source) insertV2(id int64, note, tag string) {
	s.t.Helper()
	c := insert(id, note)
	s.at = s.at.Add(time.Second)
	envelope := noteEnvelopeV2{After: &noteRowV2{ID: id, Note: &note, Tag: &tag}, Source: noteSource{TsMs: s.at.UnixMilli()}, Op: string(OpCreate)}
	records := []*kgo.Record{{Key: encode(s.t, notesKeyID, notesKey, noteKey{ID: id}), Value: encode(s.t, notesValueV2ID, notesValueV2, envelope), Partition: s.partitionOf(c)}}
	s.write(records)
	s.rows[id], s.seen[id] = &note, true
	s.logged(records, []*change{&c})
}

// A topic of several partitions holds each version of its schema in some
// partitions, as one is read past a new version while another still holds
// the one before: the table neither marks the new column dropped nor stops
// when it comes back.
func TestVersionsReadAcrossPartitionsKeepTheirColumns(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 2)
	r := &reports{}
	e, d := newEngine(s, r), notesDestination(account)
	e.Decoder.Schemas = schemas{notesKeyID: notesKey, notesValueID: notesValue, notesValueV2ID: notesValueV2}
	e.BatchChanges = 100
	s.poll(insert(1, "a"), insert(2, "b"))
	catchUp(t, e, db, d)

	s.insertV2(4, "d", "new")
	s.poll(insert(3, "c"), insert(5, "e"))
	s.insertV2(6, "f", "newer")
	s.poll(insert(7, "g"))
	catchUp(t, e, db, d)
	if last := r.latest(); last.State != v1alpha1.TableMerging {
		t.Errorf("%+v", last)
	}
	if got, want := landed(t, db), s.want(); got != want {
		t.Errorf("landed\n%s\nwant\n%s", got, want)
	}
	if got := query(t, db, "SELECT ID, COALESCE(TAG, '-') FROM NOTES ORDER BY ID"); got != "1 -\n2 -\n3 -\n4 new\n5 -\n6 newer\n7 -" {
		t.Errorf("tags\n%s", got)
	}
	if got := query(t, db, "SELECT COALESCE(COMMENT, '') FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = 'NOTES' AND COLUMN_NAME = 'TAG'"); strings.HasPrefix(got, droppedPrefix) {
		t.Errorf("TAG is marked dropped: %s", got)
	}
}

func TestAResyncOfSeveralPartitionsReplacesTheTable(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"), insert(4, "d"))
	d := notesDestination(account)
	catchUp(t, newEngine(s, &reports{}), db, d)
	exec(t, db, "UPDATE NOTES SET NOTE = 'by hand' WHERE ID = 1")

	const request = "2026-12-02T10:00:00Z"
	r := &reports{}
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
	if r.resync == nil || r.resync.State != v1alpha1.ResyncCopying {
		t.Fatalf("resync %+v, want copying", r.resync)
	}
	copyTable := copyPrefix + r.resync.Attempt
	key := "notes/" + r.resync.Attempt
	from := ends(t, s)
	if got, want := offsetsRows(t, db, copyTable), joinRows(from, from); got != want {
		t.Errorf("the copy's rows\n%s\nwant one per partition from its end\n%s", got, want)
	}

	s.poll(s.scanRows()...)
	s.poll(update(4, "d2"), insert(5, "e"))
	done := withRequest(d, request, Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{key}})
	catchUp(t, newEngine(s, r), db, done)
	if got, want := landed(t, db), s.want(); got != want || r.resync.State != v1alpha1.ResyncDone {
		t.Errorf("resync %+v, the table holds\n%s\nwant\n%s", r.resync, got, want)
	}
	if got, want := offsetsRows(t, db, "NOTES"), joinRows(ends(t, s), []int64{-1, -1, -1}); got != want {
		t.Errorf("the table's rows\n%s\nwant\n%s", got, want)
	}
	s.poll(insert(6, "f"))
	catchUp(t, newEngine(s, r), db, done)
	if got, want := landed(t, db), s.want(); got != want {
		t.Errorf("after the resync, landed\n%s\nwant\n%s", got, want)
	}
}

// A partition whose offsets fail to list starts nothing: a resync waits
// for them rather than starting its copy at no offset in that partition.
func TestAResyncWaitsForEveryPartitionsOffsets(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
	d := notesDestination(account)
	catchUp(t, newEngine(s, &reports{}), db, d)

	listed := ends(t, s)
	var failing atomic.Bool
	failing.Store(true)
	s.cluster.ControlKey(int16(kmsg.ListOffsets), func(request kmsg.Request) (kmsg.Response, error, bool) {
		s.cluster.KeepControl()
		if !failing.Load() {
			return nil, nil, false
		}
		list := request.(*kmsg.ListOffsetsRequest)
		response := list.ResponseKind().(*kmsg.ListOffsetsResponse)
		for _, topic := range list.Topics {
			answer := kmsg.NewListOffsetsResponseTopic()
			answer.Topic = topic.Topic
			for _, p := range topic.Partitions {
				partition := kmsg.NewListOffsetsResponseTopicPartition()
				partition.Partition, partition.LeaderEpoch = p.Partition, -1
				switch {
				case p.Partition == 1:
					partition.ErrorCode = kerr.UnknownServerError.Code
				case p.Timestamp == -2:
					partition.Offset = 0
				default:
					partition.Offset = listed[p.Partition]
				}
				answer.Partitions = append(answer.Partitions, partition)
			}
			response.Topics = append(response.Topics, answer)
		}
		return response, nil, true
	})

	const request = "2026-12-02T10:00:00Z"
	r := &reports{}
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
	if got := query(t, db, "SELECT COUNT(*) FROM "+snowflake.Identifier(testNames.Offsets)+" WHERE RESYNC_OF = 'NOTES'"); got != "0" || r.resync != nil {
		t.Errorf("the resync %+v started, with %s rows, while partition 1's offsets were not listed", r.resync, got)
	}
	failing.Store(false)
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
	if r.resync == nil || r.resync.State != v1alpha1.ResyncCopying {
		t.Fatalf("resync %+v, want copying once the offsets list", r.resync)
	}
	if got, want := offsetsRows(t, db, copyPrefix+r.resync.Attempt), joinRows(listed, listed); got != want {
		t.Errorf("the copy's rows\n%s\nwant one per partition from its end\n%s", got, want)
	}
}

// joinRows writes offsetsRows' rows of next and from offsets.
func joinRows(next, from []int64) string {
	var lines []string
	for p := range next {
		lines = append(lines, fmt.Sprintf("%d %d %d", p, next[p], from[p]))
	}
	return strings.Join(lines, "\n")
}

// A copy that merged into one partition only, then was dropped, fails its
// resync rather than replacing the table with nothing.
func TestACopyMergedInOnePartitionThenDroppedFails(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
	d := notesDestination(account)
	catchUp(t, newEngine(s, &reports{}), db, d)
	const request = "2026-12-02T10:00:00Z"
	r := &reports{}
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
	key := "notes/" + r.resync.Attempt
	s.poll(read(3, "c"))
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{State: v1alpha1.SnapshotRunning, Resyncs: []string{key}}))
	exec(t, db, "DROP TABLE "+copyPrefix+r.resync.Attempt)
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{key}}))
	if r.resync.State != v1alpha1.ResyncFailed || !strings.Contains(r.resync.Message, "is gone, though rows merged into it") {
		t.Errorf("resync %+v, want failed", r.resync)
	}
	if got := landed(t, db); got != "1 a\n2 b\n3 c" {
		t.Errorf("the table holds\n%s", got)
	}
}

// A topic made again with fewer partitions stops the table, and its resync
// leaves it the new topic's partitions alone.
func TestAResyncAfterTheTopicIsMadeAgainWithFewerPartitions(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
	d := notesDestination(account)
	catchUp(t, newEngine(s, &reports{}), db, d)
	s.partitions = 2
	s.remake()
	s.poll(insert(4, "d"))
	r := &reports{}
	catchUp(t, newEngine(s, r), db, d)
	if last := r.latest(); last.State != v1alpha1.TableStopped || !strings.HasPrefix(last.Message, "The source's topic app.public.notes was made again") {
		t.Fatalf("%+v", last)
	}

	const request = "2026-12-02T10:00:00Z"
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
	key := "notes/" + r.resync.Attempt
	s.poll(s.scanRows()...)
	done := withRequest(d, request, Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{key}})
	catchUp(t, newEngine(s, r), db, done)
	if r.resync.State != v1alpha1.ResyncDone {
		t.Fatalf("resync %+v", r.resync)
	}
	if got, want := offsetsRows(t, db, "NOTES"), joinRows(ends(t, s), []int64{-1, -1}); got != want {
		t.Errorf("the table's rows\n%s\nwant the new topic's two\n%s", got, want)
	}
	s.poll(insert(5, "e"))
	catchUp(t, newEngine(s, r), db, done)
	if last := r.latest(); last.State != v1alpha1.TableMerging || !strings.Contains(landed(t, db), "5 e") {
		t.Errorf("%+v, landed\n%s", last, landed(t, db))
	}
}

func TestATableOfSeveralPartitionsStartsInPlace(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
	s.poll(insert(4, "d"))
	s.dropFirstOf(1, 1)
	d := notesDestination(account)

	r := &reports{}
	catchUp(t, newEngine(s, r), db, d)
	if r.resync == nil || r.resync.RequestedAt != v1alpha1.ResyncStart || !strings.HasPrefix(r.resync.Attempt, "start-") {
		t.Fatalf("resync %+v, want the table starting in place", r.resync)
	}
	key := "notes/" + r.resync.Attempt
	s.poll(s.scanRows()...)
	d.Tables[0].Scan = Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{key}}
	catchUp(t, newEngine(s, r), db, d)
	catchUp(t, newEngine(s, r), db, d)
	if r.resync.State != v1alpha1.ResyncDone || r.latest().State != v1alpha1.TableMerging {
		t.Errorf("resync %+v, table %s; want done and merging", r.resync, r.latest().State)
	}
	if got, want := offsetsRows(t, db, "NOTES"), joinRows(ends(t, s), []int64{-1, -1, -1}); got != want {
		t.Errorf("the table's rows\n%s\nwant every partition's start done\n%s", got, want)
	}
	if got, want := landed(t, db), s.want(); got != want {
		t.Errorf("landed\n%s\nwant\n%s", got, want)
	}
}

func TestPositionsBefore(t *testing.T) {
	batch := []Change{
		{Partition: 0, Offset: 4},
		{Partition: 1, Offset: 10},
		{Partition: 0, Offset: 5},
		{Partition: 2, Offset: 7},
		{Partition: 1, Offset: 11},
		{Partition: 0, Offset: 6},
	}
	to := []int64{9, 14, 8}
	for _, c := range []struct {
		before int
		want   []int64
	}{
		{0, []int64{4, 10, 7}},
		{2, []int64{5, 11, 7}},
		{4, []int64{6, 11, 8}},
		{6, []int64{9, 14, 8}},
	} {
		if got := positionsBefore(batch, c.before, to); !slices.Equal(got, c.want) {
			t.Errorf("before %d: %v, want %v", c.before, got, c.want)
		}
	}
}

func TestFoldRefusesAKeyInTwoPartitions(t *testing.T) {
	table := textTable(t)
	first, second := textChange(0, 1, OpCreate, "a"), textChange(5, 1, OpUpdate, "b")
	other := textChange(1, 2, OpCreate, "c")
	first.Partition, second.Partition, first.partitioned, second.partitioned = 1, 2, true, true
	first.Table, second.Table, other.Table = table, table, table
	_, err := Fold(table, []Change{first, other, second})
	var changeErr *ChangeError
	if !errors.As(err, &changeErr) || !errors.Is(err, ErrKeyMoved) || changeErr.At != (Place{Partition: 2, Offset: 5, Partitioned: true}) {
		t.Errorf("Fold: %v", err)
	}
}

func TestOnlyAMergeOfSeveralPartitionsCountsMovedKeys(t *testing.T) {
	for _, w := range []write{{}, {copy: true}, {merged: true}} {
		if sql := positionSQL(`"OFFSETS"`, w, 3); strings.Contains(sql, "$MOVED") {
			t.Errorf("%+v: %s", w, sql)
		}
	}
	if sql := positionSQL(`"OFFSETS"`, write{merged: true, moved: "SET MOVED = 0"}, 3); !strings.Contains(sql, "$MOVED = 0") {
		t.Errorf("a merge's positions are not guarded: %s", sql)
	}
}

// A table whose changes in one partition its retention dropped before it
// merged them stops, naming the partition.
func TestATableBehindOnePartitionStops(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSourceOf(t, 3)
	d := notesDestination(account)
	s.poll(insert(3, "c"), insert(6, "f"), insert(9, "i"), insert(1, "a"))
	catchUp(t, newEngine(s, &reports{}), db, d)
	s.poll(insert(4, "d"))
	s.poll(insert(7, "g"))
	s.dropFirstOf(1, ends(t, s)[1])
	r := &reports{}
	catchUp(t, newEngine(s, r), db, d)
	want := "The table fell behind partition 1 of the source's topic app.public.notes, whose retention dropped its changes from offset 2 to 6: resync the table."
	if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != want {
		t.Errorf("%+v", last)
	}
}

// The replace's own check, for a sink that moved the table on after
// finish read the rows: a copy behind the table in any partition, or
// without a partition's row, replaces nothing.
func TestAReplaceRefusesACopyBehindInAnyPartition(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	session := openSession(t, db)
	kafka := topicState{exists: true, id: "topic-1", partitions: []partitionState{{end: 10}, {end: 20}, {end: 30}}}
	live := func(next ...int64) {
		t.Helper()
		position := startPosition(notesTopic, "topic-1", len(next))
		if err := session.Record(t.Context(), "NOTES", position.movedTo(next), false); err != nil {
			t.Fatal(err)
		}
	}
	live(5, 15, 25)
	if err := session.startAttempt(t.Context(), "NOTES", "request", "ATTEMPT1", notesTopic, kafka, kafka.ends()); err != nil {
		t.Fatal(err)
	}
	_, attempt, err := session.resyncRows(t.Context(), "NOTES")
	if err != nil || attempt == nil {
		t.Fatalf("the attempt %+v, %v", attempt, err)
	}
	replace := func(when string, want bool) {
		t.Helper()
		before := offsetsRows(t, db, "NOTES")
		replaced, err := session.replace(t.Context(), "NOTES", attempt, nil)
		if err != nil || replaced != want {
			t.Fatalf("%s: replaced %t, %v; want %t", when, replaced, err, want)
		}
		if !want && offsetsRows(t, db, "NOTES") != before {
			t.Errorf("%s: the table's rows changed to\n%s", when, offsetsRows(t, db, "NOTES"))
		}
	}

	live(5, 21, 25)
	replace("the table is ahead in partition 1", false)
	exec(t, db, "DELETE FROM "+snowflake.Identifier(testNames.Offsets)+" WHERE TABLE_NAME = 'NOTES' AND PARTITION = 1")
	live(5, 15, 25)
	exec(t, db, "DELETE FROM "+snowflake.Identifier(testNames.Offsets)+" WHERE TABLE_NAME = '"+attempt.Table+"' AND PARTITION = 2")
	replace("the copy lacks partition 2", false)
	exec(t, db, "INSERT INTO "+snowflake.Identifier(testNames.Offsets)+" (TABLE_NAME, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, REQUEST, RESYNC_OF, RESYNC_FROM) VALUES ('"+attempt.Table+"', '"+notesTopic+"', 'topic-1', 2, 30, 'request', 'NOTES', 30)")
	replace("the copy is ahead in every partition", true)
	if got, want := offsetsRows(t, db, "NOTES"), "0 10 -1\n1 20 -1\n2 30 -1"; got != want {
		t.Errorf("the table's rows\n%s\nwant the copy's\n%s", got, want)
	}
}

// A partition that gives no records fails the read after the poll's
// timeout, however busy the others are: one read to its end is fetched no
// more, so that their new records cannot keep the poll from timing out.
func TestAPartitionGivingNoRecordsFailsTheReadWhileOthersWrite(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	d := notesDestination(account)
	s := newSourceOf(t, 2)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"), insert(4, "d"))
	s.cluster.ControlKey(int16(kmsg.Fetch), func(request kmsg.Request) (kmsg.Response, error, bool) {
		s.cluster.KeepControl()
		for i := range request.(*kmsg.FetchRequest).Topics {
			topic := &request.(*kmsg.FetchRequest).Topics[i]
			topic.Partitions = slices.DeleteFunc(topic.Partitions, func(p kmsg.FetchRequestTopicPartition) bool { return p.Partition == 1 })
		}
		return nil, nil, false
	})
	writer, err := kgo.NewClient(append(s.kafka(), kgo.DefaultProduceTopic(notesTopic), kgo.RecordPartitioner(kgo.ManualPartitioner()))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(writer.Close)
	note := "later"
	key := encode(t, notesKeyID, notesKey, noteKey{ID: 100})
	value := encode(t, notesValueID, notesValue, noteEnvelope{After: &noteRow{ID: 100, Note: &note}, Source: noteSource{TsMs: s.at.UnixMilli()}, Op: string(OpCreate)})
	writing, stop := context.WithCancel(t.Context())
	defer stop()
	go func() {
		for writing.Err() == nil {
			writer.ProduceSync(writing, &kgo.Record{Key: key, Value: value, Partition: 0})
			time.Sleep(20 * time.Millisecond)
		}
	}()

	var logs syncBuffer
	r := &reports{}
	e := newEngine(s, r)
	e.BatchChanges = 100_000
	e.PollTimeout = 2 * time.Second
	e.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if err := e.CatchUp(ctx, db, d); err != nil || ctx.Err() != nil {
		t.Fatalf("the catch-up ended with %v after %v, still reading", err, ctx.Err())
	}
	if want := "gave no records of partition 1 after offset 0 within 2s"; !strings.Contains(logs.String(), want) {
		t.Errorf("logged\n%s\nwant %q; reported %+v, landed\n%s", logs.String(), want, r.latest(), landed(t, db))
	}
}

// syncBuffer is a buffer that goroutines write to at once.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}
