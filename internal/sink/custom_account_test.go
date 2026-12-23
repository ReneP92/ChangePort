package sink

import (
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// program is a custom source's program writing the topic orders, of three
// partitions, each key in the partition of its ID modulo three, its keys
// and values Avro of the topic's own schemas.
type program struct {
	t        *testing.T
	cluster  *kfake.Cluster
	producer *kgo.Client
	registry schemas
	subjects *subjects
	at       time.Time
}

func newProgram(t *testing.T) *program {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, ordersTopic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.DefaultProduceTopic(ordersTopic), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	registry, subjects := ordersRegistry()
	return &program{t: t, cluster: cluster, producer: producer, registry: registry, subjects: subjects, at: time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)}
}

func (p *program) write(partition int32, key, value []byte) {
	p.t.Helper()
	p.at = p.at.Add(time.Second)
	record := &kgo.Record{Partition: partition, Key: key, Value: value, Timestamp: p.at}
	if err := p.producer.ProduceSync(p.t.Context(), record).FirstErr(); err != nil {
		p.t.Fatal(err)
	}
}

func (p *program) upsert(id int64, total float64) {
	p.t.Helper()
	p.write(int32(id%3), encode(p.t, ordersKeyID, ordersKey, orderKey{ID: id}), encode(p.t, ordersValueV1, ordersV1, orderV1{ID: id, Total: total}))
}

func (p *program) tombstone(id int64) {
	p.t.Helper()
	p.write(int32(id%3), encode(p.t, ordersKeyID, ordersKey, orderKey{ID: id}), nil)
}

// ends are the ends of the topic's partitions, as the topic joining a
// custom source records them.
func (p *program) ends() []int64 {
	p.t.Helper()
	listed, err := kadm.NewClient(p.producer).ListEndOffsets(p.t.Context(), ordersTopic)
	if err != nil {
		p.t.Fatal(err)
	}
	ends := make([]int64, 3)
	for partition := range ends {
		offset, _ := listed.Lookup(ordersTopic, int32(partition))
		ends[partition] = offset.Offset
	}
	return ends
}

func (p *program) engine(r Reporter) *Engine {
	return &Engine{
		Kafka: []kgo.Opt{kgo.SeedBrokers(p.cluster.ListenAddrs()...)}, Decoder: &Decoder{Schemas: p.registry, Subjects: p.subjects},
		Reporter: r, BatchChanges: 3, Backoff: time.Millisecond,
	}
}

// ordersTable is the custom source's topic, as a destination's table.
var ordersTable = cdc.Table{Name: ordersTopic}

func ordersDestination(account snowflake.Account, joinedAt []int64) Destination {
	return Destination{
		Name: "orders", Source: "shop", Custom: true, Names: testNames, Account: account,
		Tables: []DestinationTable{{Table: ordersTable, Warehouse: "ORDERS", Scan: Scan{Topic: true}, JoinedAt: joinedAt}},
	}
}

// landedOrders is the warehouse table's rows, by ID.
func landedOrders(t *testing.T, db *sql.DB) string {
	t.Helper()
	return query(t, db, "SELECT ID, IFF("+columnDeleted+", 'deleted', TO_VARCHAR(TOTAL)) FROM ORDERS ORDER BY ID")
}

func lines(rows ...string) string { return strings.Join(rows, "\n") }

// A topic that held messages before it joined its source lands only what
// came after; a resync rebuilds the table from the same place.
func TestACustomTopicLandsWhatCameAfterItJoined(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	p := newProgram(t)
	for id := range int64(6) {
		p.upsert(id+1, 1)
	}
	joinedAt := p.ends()
	p.upsert(2, 2)
	p.upsert(4, 4)
	p.upsert(7, 7)
	p.tombstone(3)
	r := &reports{}
	d := ordersDestination(account, joinedAt)
	catchUp(t, p.engine(r), db, d)
	want := lines("2 2", "3 deleted", "4 4", "7 7")
	if got := landedOrders(t, db); got != want {
		t.Fatalf("landed\n%s\nwant only what came after the topic joined\n%s", got, want)
	}
	if progress := r.latest(); progress.State != v1alpha1.TableMerging {
		t.Errorf("progress %+v, want merging", progress)
	}
	// When each was written, as its Kafka timestamp says.
	if got, want := query(t, db, "SELECT TO_VARCHAR(MAX("+columnChangedAt+"), 'YYYY-MM-DD HH24:MI:SS') FROM ORDERS"), p.at.Format(time.DateTime); got != want {
		t.Errorf("the latest change was written at %s, want %s", got, want)
	}

	exec(t, db, "UPDATE ORDERS SET TOTAL = 0 WHERE ID = 4")
	exec(t, db, "DELETE FROM ORDERS WHERE ID = 7")
	resync := d
	resync.Requests = map[cdc.Table]string{ordersTable: "2026-12-22T10:00:00Z"}
	catchUp(t, p.engine(r), db, resync)
	if r.resync == nil || r.resync.State != v1alpha1.ResyncDone {
		t.Fatalf("resync %+v, want done in one catch-up: the copy reads the topic itself", r.resync)
	}
	if got := landedOrders(t, db); got != want {
		t.Errorf("after the resync, landed\n%s\nwant\n%s", got, want)
	}
	p.upsert(8, 8)
	catchUp(t, p.engine(r), db, resync)
	if got, want := landedOrders(t, db), lines(want, "8 8"); got != want {
		t.Errorf("after the resync, a write landed\n%s\nwant\n%s", got, want)
	}
}

// A message that breaks the rules stops the table at it, its earlier
// changes landed; skipped, the table resumes, and a resync skips it too.
func TestACustomTopicStopsAtAMessageThatBreaksTheRulesUntilSkipped(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	p := newProgram(t)
	p.upsert(1, 1)
	p.write(1, []byte("not avro"), encode(t, ordersValueV1, ordersV1, orderV1{ID: 4, Total: 4}))
	p.upsert(4, 4)
	p.upsert(3, 3)
	r := &reports{}
	d := ordersDestination(account, nil)
	catchUp(t, p.engine(r), db, d)
	stopped := r.latest()
	id, err := kadm.NewClient(p.producer).Metadata(t.Context(), ordersTopic)
	if err != nil {
		t.Fatal(err)
	}
	topic := id.Topics[ordersTopic].ID
	topicID := hex.EncodeToString(topic[:])
	wantAt := v1alpha1.MessagePlace{Topic: ordersTopic, TopicID: topicID, Partition: 1, Offset: 1}
	if want := "The message at partition 1, offset 1 has a key that is not Avro in Confluent's wire format."; stopped.State != v1alpha1.TableStopped || stopped.Message != want ||
		stopped.StoppedAt == nil || *stopped.StoppedAt != wantAt {
		t.Fatalf("progress %+v at %+v, want stopped at %+v with %q", stopped, stopped.StoppedAt, wantAt, want)
	}
	if next := positionOf(t, db, "ORDERS").Partitions[1].Next; next != 1 || !strings.Contains(landedOrders(t, db), "1 1") {
		t.Errorf("partition 1 is at %d, landed\n%s\nwant its change before the message landed", next, landedOrders(t, db))
	}

	d.Tables[0].Skips, d.Tables[0].Resume = []v1alpha1.MessagePlace{wantAt}, true
	if err := p.engine(r).Resync(t.Context(), db, d); err != nil {
		t.Fatal(err)
	}
	want := lines("1 1", "3 3", "4 4")
	if got, progress := landedOrders(t, db), r.latest(); got != want || progress.State != v1alpha1.TableMerging || progress.StoppedAt != nil {
		t.Errorf("skipped, woken: progress %+v, landed\n%s\nwant\n%s", progress, got, want)
	}

	resync := d
	resync.Requests = map[cdc.Table]string{ordersTable: "2026-12-22T10:00:00Z"}
	catchUp(t, p.engine(r), db, resync)
	if got := landedOrders(t, db); r.resync == nil || r.resync.State != v1alpha1.ResyncDone || got != want {
		t.Errorf("resync %+v, landed\n%s\nwant\n%s", r.resync, got, want)
	}
}

// A message of another topic's schema stops the table.
func TestACustomTopicStopsAtAnotherTopicsSchema(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	p := newProgram(t)
	p.upsert(1, 1)
	p.write(2, encode(t, ordersKeyID, ordersKey, orderKey{ID: 2}), encode(t, paymentsValue, payments, orderKey{ID: 2}))
	r := &reports{}
	catchUp(t, p.engine(r), db, ordersDestination(account, nil))
	if progress := r.latest(); progress.State != v1alpha1.TableStopped || progress.StoppedAt == nil || progress.StoppedAt.Partition != 2 ||
		!strings.Contains(progress.Message, "which is no version of orders-value") {
		t.Errorf("progress %+v at %+v, want stopped at partition 2", progress, progress.StoppedAt)
	}
}

// A topic that joined its source again resumes, unless messages were
// written to it while it was out, which are not the source's: then its
// table stops, asking for a resync, whose copy reads from where the topic
// joined again, waits at a message that breaks the rules as its table
// would stop there, and once the message is skipped goes on and replaces
// the warehouse table's rows.
func TestATopicWrittenWhileOutOfItsSourceWaitsForAResync(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	p := newProgram(t)
	p.upsert(1, 1)
	p.upsert(2, 2)
	r := &reports{}
	d := ordersDestination(account, nil)
	catchUp(t, p.engine(r), db, d)

	// Out of its source and back, nothing written meanwhile.
	d.Tables[0].JoinedAt = p.ends()
	p.upsert(3, 3)
	catchUp(t, p.engine(r), db, d)
	before := lines("1 1", "2 2", "3 3")
	if got := landedOrders(t, db); got != before || r.latest().State != v1alpha1.TableMerging {
		t.Fatalf("joined again with nothing written meanwhile, progress %+v, landed\n%s\nwant\n%s", r.latest(), got, before)
	}

	// Written meanwhile, by the customer's own user.
	gapFrom := p.ends()[2]
	p.upsert(2, 20)
	rejoined := d
	rejoined.Tables = []DestinationTable{d.Tables[0]}
	rejoined.Tables[0].JoinedAt = p.ends()
	catchUp(t, p.engine(r), db, rejoined)
	want := fmt.Sprintf("Partition 2 of the topic orders holds messages from offset %d to %d, written while the topic was out of its source, which are not the source's: resync the table.", gapFrom, gapFrom+1)
	if progress := r.latest(); progress.State != v1alpha1.TableStopped || progress.StoppedAt != nil || progress.Message != want {
		t.Fatalf("progress %+v, want stopped, with nothing to skip, and %q", progress, want)
	}
	if got := landedOrders(t, db); got != before {
		t.Errorf("stopped, landed\n%s\nwant\n%s", got, before)
	}

	p.write(1, []byte("not avro"), encode(t, ordersValueV1, ordersV1, orderV1{ID: 4, Total: 4}))
	p.upsert(4, 4)
	p.upsert(5, 5)
	rejoined.Requests = map[cdc.Table]string{ordersTable: "2026-12-22T10:00:00Z"}
	catchUp(t, p.engine(r), db, rejoined)
	joinedAgain := rejoined.Tables[0].JoinedAt
	waiting := r.resync
	if waiting == nil || waiting.State != v1alpha1.ResyncCopying || waiting.StoppedAt == nil ||
		waiting.StoppedAt.Partition != 1 || waiting.StoppedAt.Offset != joinedAgain[1] ||
		waiting.Message != fmt.Sprintf("The message at partition 1, offset %d has a key that is not Avro in Confluent's wire format.", joinedAgain[1]) {
		t.Fatalf("resync %+v, want its copy waiting at partition 1, offset %d", waiting, joinedAgain[1])
	}
	if got := landedOrders(t, db); got != before {
		t.Errorf("while the copy waits, landed\n%s\nwant the rows from before\n%s", got, before)
	}
	// Caught up again, it waits there again, and fails nothing.
	catchUp(t, p.engine(r), db, rejoined)
	if r.resync == nil || r.resync.State != v1alpha1.ResyncCopying || r.resync.StoppedAt == nil || *r.resync.StoppedAt != *waiting.StoppedAt {
		t.Fatalf("caught up again, resync %+v, want it still waiting at %+v", r.resync, waiting.StoppedAt)
	}

	rejoined.Tables[0].Skips = []v1alpha1.MessagePlace{*waiting.StoppedAt}
	if err := p.engine(r).Resync(t.Context(), db, rejoined); err != nil {
		t.Fatal(err)
	}
	after := lines("4 4", "5 5")
	if got := landedOrders(t, db); r.resync == nil || r.resync.State != v1alpha1.ResyncDone || r.resync.StoppedAt != nil || got != after {
		t.Errorf("skipped, resync %+v, landed\n%s\nwant only what came after the topic joined again\n%s", r.resync, got, after)
	}
	p.upsert(6, 6)
	catchUp(t, p.engine(r), db, rejoined)
	if got, want := landedOrders(t, db), lines(after, "6 6"); r.latest().State != v1alpha1.TableMerging || got != want {
		t.Errorf("resynced, progress %+v, landed\n%s\nwant\n%s", r.latest(), got, want)
	}
}

// The topic's latest schemas that make no table stop it, with nothing to
// skip; a later value version that can land puts it right, at the next
// catch-up.
func TestACustomTopicsSchemasThatCannotLandStopItUntilAVersionCan(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	p := newProgram(t)
	p.upsert(1, 1)
	r := &reports{}
	d := ordersDestination(account, nil)
	catchUp(t, p.engine(r), db, d)

	const withoutKey, fixed = 16, 17
	p.registry[withoutKey] = avro.MustParse(`{"type": "record", "name": "Order", "namespace": "shop", "fields": [{"name": "total", "type": "double"}]}`)
	p.registry[fixed] = ordersV2
	p.subjects.ids[ordersValSubj] = append(p.subjects.ids[ordersValSubj], withoutKey)
	p.upsert(2, 2)
	catchUp(t, p.engine(r), db, d)
	want := "The latest versions of orders-key and orders-value cannot land: the key's field id is not the value's. Register a version of orders-value the table can land, and it goes on at its next catch-up."
	if progress := r.latest(); progress.State != v1alpha1.TableStopped || progress.StoppedAt != nil || progress.Message != want {
		t.Fatalf("progress %+v, want stopped with nothing to skip, and %q", progress, want)
	}

	p.subjects.ids[ordersValSubj] = append(p.subjects.ids[ordersValSubj], fixed)
	catchUp(t, p.engine(r), db, d)
	if got, want := landedOrders(t, db), lines("1 1", "2 2"); r.latest().State != v1alpha1.TableMerging || got != want {
		t.Errorf("a version that can land registered, progress %+v, landed\n%s\nwant\n%s", r.latest(), got, want)
	}
}
