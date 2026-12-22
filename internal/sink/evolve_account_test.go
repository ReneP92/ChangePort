package sink

import (
	"fmt"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// itemsTopic is the topic of the simulated table whose columns change.
const itemsTopic = "app.public.items"

// itemColumn is a column of the simulated table: its name and its Avro
// type, which Debezium writes in a union with null for a column that may
// be null, as its key's never are.
type itemColumn struct {
	name, avroType string
}

var (
	itemID   = itemColumn{"id", `"long"`}
	itemNote = itemColumn{"note", `"string"`}
	itemSKU  = itemColumn{"sku", `"string"`}
)

// itemAmount is a numeric(precision,scale) column, as Debezium writes it.
func itemAmount(precision, scale int) itemColumn {
	return itemColumn{"amount", fmt.Sprintf(`{"type": "bytes", "logicalType": "decimal", "precision": %d, "scale": %d, "connect.parameters": {"scale": "%d", "connect.decimal.precision": "%d"}}`, precision, scale, scale, precision)}
}

// items is a Postgres table whose columns change, and its Debezium
// connector, which registers a new version of its schemas with each change
// and writes each poll in a transaction.
type items struct {
	t        *testing.T
	cluster  *kfake.Cluster
	producer *kgo.Client
	registry schemas
	key      []itemColumn
	columns  []itemColumn
	keyID    uint32
	valueID  uint32
	// avro encodes the version's messages, with a cache of its own: the
	// default caches each record's encoder by its name, which every
	// version shares. Decoding has no such trouble.
	avro avro.API
	at   time.Time
}

func newItems(t *testing.T, key []itemColumn, columns ...itemColumn) *items {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, itemsTopic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.TransactionalID("connect-app"), kgo.DefaultProduceTopic(itemsTopic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	i := &items{t: t, cluster: cluster, producer: producer, registry: schemas{}, at: time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)}
	i.alter(key, columns...)
	return i
}

// alter changes the table's key and columns, as a migration would, which
// gives its schemas a new version.
func (i *items) alter(key []itemColumn, columns ...itemColumn) {
	i.t.Helper()
	i.key, i.columns, i.avro = key, columns, avro.Config{}.Freeze()
	var keyFields, valueFields []string
	for _, c := range key {
		keyFields = append(keyFields, fmt.Sprintf(`{"name": %q, "type": %s}`, c.name, c.avroType))
	}
	for _, c := range columns {
		field := fmt.Sprintf(`{"name": %q, "type": ["null", %s], "default": null}`, c.name, c.avroType)
		if i.isKey(c) {
			field = fmt.Sprintf(`{"name": %q, "type": %s}`, c.name, c.avroType)
		}
		valueFields = append(valueFields, field)
	}
	i.keyID, i.valueID = uint32(len(i.registry)+1), uint32(len(i.registry)+2)
	// Each version parses on its own, as the registry's client parses
	// them (internal/tail): Avro's cache would keep the first Value.
	parse := func(schema string) avro.Schema {
		parsed, err := avro.ParseWithCache(schema, "", &avro.SchemaCache{})
		if err != nil {
			i.t.Fatal(err)
		}
		return parsed
	}
	i.registry[i.keyID] = parse(`{"type": "record", "name": "Key", "namespace": "app.public.items", "fields": [` + strings.Join(keyFields, ", ") + `]}`)
	i.registry[i.valueID] = parse(`{"type": "record", "name": "Envelope", "namespace": "app.public.items", "fields": [
		{"name": "before", "type": ["null", {"type": "record", "name": "Value", "fields": [` + strings.Join(valueFields, ", ") + `]}], "default": null},
		{"name": "after", "type": ["null", "Value"], "default": null},
		{"name": "source", "type": {"type": "record", "name": "Source", "namespace": "io.debezium.connector.postgresql", "fields": [{"name": "ts_ms", "type": "long"}]}},
		{"name": "op", "type": "string"}]}`)
}

func (i *items) isKey(c itemColumn) bool {
	for _, k := range i.key {
		if k.name == c.name {
			return true
		}
	}
	return false
}

// upsert writes rows as inserts or updates, each its columns' values by
// name, the columns it leaves out null.
func (i *items) upsert(rows ...map[string]any) {
	i.t.Helper()
	var records []*kgo.Record
	for _, row := range rows {
		i.at = i.at.Add(time.Second)
		key, value := map[string]any{}, map[string]any{}
		for _, c := range i.key {
			key[c.name] = row[c.name]
		}
		for _, c := range i.columns {
			// A null or the value: Avro writes a union with null as its
			// other type's.
			value[c.name] = row[c.name]
		}
		envelope := map[string]any{
			"before": nil, "after": map[string]any{"app.public.items.Value": value},
			"source": map[string]any{"ts_ms": i.at.UnixMilli()}, "op": "u",
		}
		records = append(records, &kgo.Record{Key: i.encode(i.keyID, key), Value: i.encode(i.valueID, envelope)})
	}
	ctx := i.t.Context()
	if err := i.producer.BeginTransaction(); err != nil {
		i.t.Fatal(err)
	}
	if err := i.producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
		i.t.Fatal(err)
	}
	if err := i.producer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		i.t.Fatal(err)
	}
}

// encode writes a message of the version's schema in Confluent's wire
// format.
func (i *items) encode(id uint32, value any) []byte {
	i.t.Helper()
	data, err := i.avro.Marshal(i.registry[id], value)
	if err != nil {
		i.t.Fatal(err)
	}
	return append([]byte{0, byte(id >> 24), byte(id >> 16), byte(id >> 8), byte(id)}, data...)
}

func (i *items) engine(r Reporter) *Engine {
	return &Engine{Kafka: []kgo.Opt{kgo.SeedBrokers(i.cluster.ListenAddrs()...)}, Decoder: &Decoder{Schemas: i.registry}, Reporter: r, Backoff: time.Millisecond}
}

var itemsTable = cdc.Table{Schema: "public", Name: "items"}

func itemsDestination(account snowflake.Account) Destination {
	return Destination{
		Name: "items", Source: "app", Names: testNames, Account: account,
		Tables: []DestinationTable{{Table: itemsTable, Warehouse: "ITEMS"}},
	}
}

func rat(s string) *big.Rat {
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		panic(s)
	}
	return r
}

func TestTheWarehouseTableFollowsItsSourceTablesColumns(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	key := []itemColumn{itemID}
	source := newItems(t, key, itemID, itemNote, itemAmount(10, 2))
	r := &reports{}
	e, d := source.engine(r), itemsDestination(account)
	shape := func() string {
		t.Helper()
		return query(t, db, `SELECT COLUMN_NAME, DATA_TYPE || IFF(DATA_TYPE = 'NUMBER', '(' || NUMERIC_PRECISION || ',' || NUMERIC_SCALE || ')', ''),
  CASE WHEN STARTSWITH(COMMENT, 'Changeport added') THEN 'added' WHEN STARTSWITH(COMMENT, 'Changeport saw') THEN 'dropped' ELSE '' END FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = 'ITEMS' AND NOT STARTSWITH(COLUMN_NAME, '_CHANGEPORT_') ORDER BY ORDINAL_POSITION`)
	}
	rows := func() string {
		t.Helper()
		return query(t, db, "SELECT * EXCLUDE ("+columnOffset+", "+columnChangedAt+", "+columnSyncedAt+", "+columnDeleted+", "+columnPartition+") FROM ITEMS ORDER BY ID")
	}
	expect := func(what, got, want string) {
		t.Helper()
		if got != want {
			t.Fatalf("%s:\n%s\nwant\n%s", what, got, want)
		}
	}

	source.upsert(map[string]any{"id": int64(1), "note": "a", "amount": rat("1.50")}, map[string]any{"id": int64(2), "note": "b", "amount": rat("2.25")})
	catchUp(t, e, db, d)
	if last := r.latest(); last.State != v1alpha1.TableMerging {
		t.Fatalf("after the first changes: %+v", last)
	}
	expect("the created table", shape(), "ID NUMBER(38,0) \nNOTE TEXT \nAMOUNT NUMBER(10,2) ")

	// An added column: the rows unchanged since hold null in it, and the
	// status says so.
	source.alter(key, itemID, itemNote, itemAmount(10, 2), itemSKU)
	source.upsert(map[string]any{"id": int64(1), "note": "a2", "amount": rat("1.50"), "sku": "S1"}, map[string]any{"id": int64(3), "note": "c", "sku": "S3"})
	catchUp(t, e, db, d)
	expect("the table with the added column", shape(), "ID NUMBER(38,0) \nNOTE TEXT \nAMOUNT NUMBER(10,2) \nSKU TEXT added")
	expect("the rows", rows(), "1 a2 1.50 S1\n2 b 2.25 <null>\n3 c <null> S3")
	if last := r.latest(); last.State != v1alpha1.TableMerging || last.Message != "Rows unchanged since the column SKU was added hold null in it: resync the table to fill it." {
		t.Errorf("once the column was added: %+v", last)
	}
	// The next catch-up, of nothing new, says so too.
	catchUp(t, e, db, d)
	if last := r.latest(); !strings.Contains(last.Message, "the column SKU") {
		t.Errorf("a catch-up later: %+v", last)
	}

	// A numeric of more digits widens; one of fewer leaves the column as
	// it is, which holds its values.
	source.alter(key, itemID, itemNote, itemAmount(14, 2), itemSKU)
	source.upsert(map[string]any{"id": int64(4), "note": "d", "amount": rat("123456789012.34")})
	source.alter(key, itemID, itemNote, itemAmount(8, 2), itemSKU)
	source.upsert(map[string]any{"id": int64(5), "note": "e", "amount": rat("123456.78")})
	catchUp(t, e, db, d)
	expect("the table with the widened column", shape(), "ID NUMBER(38,0) \nNOTE TEXT \nAMOUNT NUMBER(14,2) \nSKU TEXT added")
	expect("the rows", rows(), "1 a2 1.50 S1\n2 b 2.25 <null>\n3 c <null> S3\n4 d 123456789012.34 <null>\n5 e 123456.78 <null>")

	// A dropped column stays: the rows changed since keep their values in
	// it, and new rows hold null.
	source.alter(key, itemID, itemAmount(8, 2), itemSKU)
	source.upsert(map[string]any{"id": int64(1), "amount": rat("1.75"), "sku": "S1"}, map[string]any{"id": int64(6), "sku": "S6"})
	catchUp(t, e, db, d)
	expect("the table without the dropped column", shape(), "ID NUMBER(38,0) \nNOTE TEXT dropped\nAMOUNT NUMBER(14,2) \nSKU TEXT added")
	expect("the rows", rows(), "1 a2 1.75 S1\n2 b 2.25 <null>\n3 c <null> S3\n4 d 123456789012.34 <null>\n5 e 123456.78 <null>\n6 <null> <null> S6")

	// A numeric of another scale cannot change in place: the changes before
	// it land, and the table stops at it, every catch-up, until resynced.
	source.upsert(map[string]any{"id": int64(7), "sku": "S7"})
	source.alter(key, itemID, itemAmount(8, 3), itemSKU)
	source.upsert(map[string]any{"id": int64(8), "amount": rat("1.125")})
	for range 2 {
		catchUp(t, e, db, d)
		want := "Its column AMOUNT is NUMBER(14,2) in the warehouse table and now NUMBER(8,3) in the source table, which Snowflake cannot change in place, as it changes no number's scale: resync the table."
		if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != want {
			t.Fatalf("after a change of scale: %+v", last)
		}
	}
	expect("the rows before the change of scale", query(t, db, "SELECT ID FROM ITEMS WHERE ID > 5 ORDER BY ID"), "6\n7")
}

func TestAChangedPrimaryKeyStopsTheTable(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	source := newItems(t, []itemColumn{itemID}, itemID, itemSKU)
	r := &reports{}
	e, d := source.engine(r), itemsDestination(account)
	source.upsert(map[string]any{"id": int64(1), "sku": "S1"})
	catchUp(t, e, db, d)

	source.alter([]itemColumn{itemID, itemSKU}, itemID, itemSKU)
	source.upsert(map[string]any{"id": int64(1), "sku": "S2"})
	catchUp(t, e, db, d)
	want := "Its primary key is (ID) in the warehouse table and now (ID, SKU) in the source table, which the warehouse table cannot follow: resync the table."
	if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != want {
		t.Fatalf("after the key changed: %+v", last)
	}
	if got := query(t, db, "SELECT ID, SKU FROM ITEMS"); got != "1 S1" {
		t.Errorf("the warehouse table holds %q", got)
	}
}

// A column dropped and then added again stops the table: the warehouse's
// rows unchanged since would hold values Postgres no longer has.
func TestAColumnDroppedAndAddedAgainStopsTheTable(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	key := []itemColumn{itemID}
	source := newItems(t, key, itemID, itemNote, itemSKU)
	r := &reports{}
	e, d := source.engine(r), itemsDestination(account)
	source.upsert(map[string]any{"id": int64(1), "note": "a", "sku": "S1"})
	catchUp(t, e, db, d)
	source.alter(key, itemID, itemSKU)
	source.upsert(map[string]any{"id": int64(2), "sku": "S2"})
	catchUp(t, e, db, d)
	source.alter(key, itemID, itemSKU, itemNote)
	source.upsert(map[string]any{"id": int64(3), "sku": "S3", "note": "c"})
	catchUp(t, e, db, d)
	want := "Its column NOTE was dropped from the source table and added again, so the warehouse table's rows unchanged since hold values Postgres no longer has: resync the table."
	if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != want {
		t.Fatalf("after the column came back: %+v", last)
	}
	if got := query(t, db, "SELECT ID, NOTE FROM ITEMS ORDER BY ID"); got != "1 a\n2 <null>" {
		t.Errorf("the warehouse table holds %q", got)
	}
}

// Two sinks adding the same column at once both go on, with the column
// added once.
func TestTwoSinksAddingAColumnAtOnceBothGoOn(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	source := newItems(t, []itemColumn{itemID}, itemID, itemNote)
	source.upsert(map[string]any{"id": int64(1), "note": "a"})
	catchUp(t, source.engine(&reports{}), db, itemsDestination(account))

	source.alter([]itemColumn{itemID}, itemID, itemNote, itemSKU, itemAmount(10, 2))
	table, err := tableOf(source.registry[source.keyID], source.registry[source.valueID])
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for n := range errs {
		wg.Go(func() {
			session, err := OpenSession(t.Context(), db, testNames)
			if err != nil {
				errs[n] = err
				return
			}
			defer func() { _ = session.Close() }()
			_, errs[n] = session.Evolve(t.Context(), "ITEMS", table, false)
		})
	}
	wg.Wait()
	for n, err := range errs {
		if err != nil {
			t.Errorf("sink %d: %v", n, err)
		}
	}
	if got := query(t, db, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = 'ITEMS' AND COLUMN_NAME IN ('SKU', 'AMOUNT')"); got != "2" {
		t.Errorf("%s added columns, want 2", got)
	}
}
