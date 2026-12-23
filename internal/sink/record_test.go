package sink

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hamba/avro/v2"
)

// subjects is a registry's subjects' versions' IDs, oldest first, which a
// test may add to, counting how often each is read.
type subjects struct {
	ids   map[string][]uint32
	reads map[string]int
}

func (s *subjects) SubjectIDs(_ context.Context, subject string) ([]uint32, error) {
	if s.reads == nil {
		s.reads = map[string]int{}
	}
	s.reads[subject]++
	return s.ids[subject], nil
}

// The schemas of a custom source's topic, orders, under their IDs, and of
// another topic.
const (
	ordersKeyID    = 11
	ordersValueV1  = 12
	ordersValueV2  = 13
	paymentsValue  = 14
	stringKeyID    = 15
	ordersTopic    = "orders"
	ordersKeySubj  = "orders-key"
	ordersValSubj  = "orders-value"
	paymentsSubj   = "payments-value"
	stringKeySubj  = "texts-key"
	stringValSubj  = "texts-value"
	defaultNote    = "none yet"
	writtenAtMilli = 1_766_390_400_000
)

var (
	ordersKey = avro.MustParse(`{"type": "record", "name": "OrderKey", "namespace": "shop", "fields": [{"name": "id", "type": "long"}]}`)
	ordersV1  = avro.MustParse(`{"type": "record", "name": "Order", "namespace": "shop", "fields": [
		{"name": "id", "type": "long"}, {"name": "total", "type": "double"}]}`)
	// The second version adds a field with a default, as FULL_TRANSITIVE
	// lets through.
	ordersV2 = avro.MustParse(`{"type": "record", "name": "Order", "namespace": "shop", "fields": [
		{"name": "id", "type": "long"}, {"name": "total", "type": "double"},
		{"name": "note", "type": "string", "default": "` + defaultNote + `"}]}`)
	payments = avro.MustParse(`{"type": "record", "name": "Payment", "namespace": "shop", "fields": [{"name": "id", "type": "long"}]}`)
)

type (
	orderKey struct {
		ID int64 `avro:"id"`
	}
	orderV1 struct {
		ID    int64   `avro:"id"`
		Total float64 `avro:"total"`
	}
	orderV2 struct {
		ID    int64   `avro:"id"`
		Total float64 `avro:"total"`
		Note  string  `avro:"note"`
	}
)

// ordersRegistry is a registry with the orders topic's key and first value
// version, and the payments topic's value.
func ordersRegistry() (schemas, *subjects) {
	registered := schemas{
		ordersKeyID: ordersKey, ordersValueV1: ordersV1, ordersValueV2: ordersV2, paymentsValue: payments,
		stringKeyID: avro.MustParse(`"string"`),
	}
	return registered, &subjects{ids: map[string][]uint32{
		ordersKeySubj: {ordersKeyID}, ordersValSubj: {ordersValueV1}, paymentsSubj: {paymentsValue},
		stringKeySubj: {stringKeyID, ordersKeyID}, stringValSubj: {ordersValueV1},
	}}
}

func decodeRecord(t *testing.T, d *Decoder, topic string, offset int64, key, value []byte) (Change, bool, error) {
	t.Helper()
	return d.DecodeRecord(t.Context(), topic, Place{Partition: 1, Offset: offset, Partitioned: true}, key, value, time.UnixMilli(writtenAtMilli))
}

// rowTexts folds one change and returns its row's texts by column.
func rowTexts(t *testing.T, change Change) map[string]string {
	t.Helper()
	rows, err := Fold(change.Table, []Change{change})
	if err != nil {
		t.Fatal(err)
	}
	texts := map[string]string{}
	for i, column := range change.Table.Columns {
		if text := rows[0].Texts[i]; text != nil {
			texts[column.Name] = *text
		}
	}
	return texts
}

func TestDecodeACustomSourcesUpsertsAndDeletes(t *testing.T) {
	registry, subjects := ordersRegistry()
	d := &Decoder{Schemas: registry, Subjects: subjects}
	key := encode(t, ordersKeyID, ordersKey, orderKey{ID: 7})

	upsert, ok, err := decodeRecord(t, d, ordersTopic, 3, key, encode(t, ordersValueV1, ordersV1, orderV1{ID: 7, Total: 9.5}))
	if err != nil || !ok {
		t.Fatalf("DecodeRecord(upsert) = %v, %v", ok, err)
	}
	if upsert.Op != OpUpdate || upsert.Offset != 3 || upsert.Partition != 1 || !upsert.CommittedAt.Equal(time.UnixMilli(writtenAtMilli)) {
		t.Errorf("upsert = %c at %d of partition %d, written at %v", upsert.Op, upsert.Offset, upsert.Partition, upsert.CommittedAt)
	}
	if got := rowTexts(t, upsert); got["ID"] != "7" || got["TOTAL"] != "9.5" {
		t.Errorf("upsert's row = %v", got)
	}
	if upsert.Table.Placeholders {
		t.Error("a custom source's row may hold Debezium's placeholders, which it never writes")
	}

	tombstone, ok, err := decodeRecord(t, d, ordersTopic, 4, key, nil)
	if err != nil || !ok {
		t.Fatalf("DecodeRecord(tombstone) = %v, %v", ok, err)
	}
	if tombstone.Op != OpDelete || tombstone.Row["id"] != int64(7) || !tombstone.Table.SameColumns(upsert.Table) {
		t.Errorf("tombstone = %c, row %v", tombstone.Op, tombstone.Row)
	}
	rows, err := Fold(upsert.Table, []Change{upsert, tombstone})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || !rows[0].Deleted || rows[0].Offset != 4 || len(rows[0].Unchanged) != 0 {
		// The upsert's values stay with the deleted row.
		t.Errorf("folded = %+v", rows)
	}
}

// Review focus: an older producer, without a field added since, and a newer
// one write the same keys; the field holds its default after the older
// one's writes, as an Avro consumer on the latest schema reads it.
func TestACustomSourcesOlderWriterGetsTheLatestSchemasDefaults(t *testing.T) {
	registry, subjects := ordersRegistry()
	subjects.ids[ordersValSubj] = []uint32{ordersValueV1, ordersValueV2}
	d := &Decoder{Schemas: registry, Subjects: subjects}
	key := encode(t, ordersKeyID, ordersKey, orderKey{ID: 7})
	newer, _, err := decodeRecord(t, d, ordersTopic, 0, key, encode(t, ordersValueV2, ordersV2, orderV2{ID: 7, Total: 1, Note: "gift"}))
	if err != nil {
		t.Fatal(err)
	}
	older, _, err := decodeRecord(t, d, ordersTopic, 1, key, encode(t, ordersValueV1, ordersV1, orderV1{ID: 7, Total: 2}))
	if err != nil {
		t.Fatal(err)
	}
	if !older.Table.SameColumns(newer.Table) {
		t.Fatalf("the older writer's table %v is not the latest's %v", older.Table.Fields, newer.Table.Fields)
	}
	if got := rowTexts(t, newer); got["NOTE"] != "gift" {
		t.Errorf("the newer writer's note = %q", got["NOTE"])
	}
	rows, err := Fold(newer.Table, []Change{newer, older})
	if err != nil {
		t.Fatal(err)
	}
	note := slices.Index(newer.Table.Fields, "note")
	if text := rows[0].Texts[note]; text == nil || *text != defaultNote || rows[0].Offset != 1 {
		t.Errorf("after the older writer's write, the note is %v, want its default %q", text, defaultNote)
	}
}

// The latest value schema is the one the decoder read as the topic's read
// started, or one a message has that is newer.
func TestACustomTopicsLatestSchemaIsReadAsItsReadStarts(t *testing.T) {
	registry, subjects := ordersRegistry()
	d := &Decoder{Schemas: registry, Subjects: subjects}
	key := encode(t, ordersKeyID, ordersKey, orderKey{ID: 7})
	v1 := encode(t, ordersValueV1, ordersV1, orderV1{ID: 7, Total: 2})
	first, _, err := decodeRecord(t, d, ordersTopic, 0, key, v1)
	if err != nil {
		t.Fatal(err)
	}
	// A version registered since is not read until the next read starts.
	subjects.ids[ordersValSubj] = []uint32{ordersValueV1, ordersValueV2}
	again, _, err := decodeRecord(t, d, ordersTopic, 1, key, v1)
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Table.Fields) != 2 || subjects.reads[ordersValSubj] != 1 {
		t.Errorf("within a read: fields %v, the value subject read %d times", again.Table.Fields, subjects.reads[ordersValSubj])
	}
	// A message of it is read as it, though.
	newer, _, err := decodeRecord(t, d, ordersTopic, 2, key, encode(t, ordersValueV2, ordersV2, orderV2{ID: 7, Total: 1, Note: "gift"}))
	if err != nil || len(newer.Table.Fields) != 3 {
		t.Fatalf("a newer version's message: %v, fields %v", err, newer.Table.Fields)
	}
	d.ForgetSubjects(ordersTopic)
	later, _, err := decodeRecord(t, d, ordersTopic, 3, key, v1)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Table.Fields) != 2 || len(later.Table.Fields) != 3 {
		t.Errorf("before the version: %v; once the next read started: %v", first.Table.Fields, later.Table.Fields)
	}
}

// Review focus: a tombstone as a topic's very first message, before it has
// a value schema, changes nothing and does not stop the table.
func TestATombstoneBeforeAnyValueSchemaChangesNothing(t *testing.T) {
	registry, subjects := ordersRegistry()
	delete(subjects.ids, ordersValSubj)
	d := &Decoder{Schemas: registry, Subjects: subjects}
	_, ok, err := decodeRecord(t, d, ordersTopic, 0, encode(t, ordersKeyID, ordersKey, orderKey{ID: 7}), nil)
	if ok || err != nil {
		t.Errorf("DecodeRecord() = %v, %v; want no change and no error", ok, err)
	}
}

// A message that breaks the rules stops the table, saying what is wrong.
func TestDecodeRefusesMessagesThatBreakTheRules(t *testing.T) {
	registry, subjects := ordersRegistry()
	key := func(t *testing.T) []byte { return encode(t, ordersKeyID, ordersKey, orderKey{ID: 7}) }
	value := func(t *testing.T) []byte { return encode(t, ordersValueV1, ordersV1, orderV1{ID: 7, Total: 2}) }
	for _, test := range []struct {
		name       string
		topic      string
		key, value func(*testing.T) []byte
		want       string
	}{
		{"no key", ordersTopic, func(*testing.T) []byte { return nil }, value, "has no key, which its row merges by"},
		{"a key that is no Avro", ordersTopic, func(*testing.T) []byte { return []byte("7") }, value, "has a key that is not Avro in Confluent's wire format"},
		{"a value that is no Avro", ordersTopic, key, func(*testing.T) []byte { return []byte(`{"id": 7}`) }, "has a value that is not Avro in Confluent's wire format"},
		{
			"another topic's value schema", ordersTopic, key, func(t *testing.T) []byte { return encode(t, paymentsValue, payments, orderKey{ID: 7}) },
			"has a value of schema 14, which is no version of orders-value: its writer must use the topic's own schemas",
		},
		{
			"another topic's key schema", "payments", key, func(t *testing.T) []byte { return encode(t, paymentsValue, payments, orderKey{ID: 7}) },
			"has a key of schema 11, which is no version of payments-key",
		},
		{
			"a key of an earlier version that cannot land", "texts", func(t *testing.T) []byte { return encode(t, stringKeyID, avro.MustParse(`"string"`), "7") }, value,
			"has a key of schema 15, an earlier version of texts-key, which cannot land with the latest version of texts-value: the key schema is no Avro record",
		},
		{
			"a key that is not its value's", ordersTopic, func(t *testing.T) []byte { return encode(t, ordersKeyID, ordersKey, orderKey{ID: 8}) }, value,
			`has a key whose id is "8", and a value whose id is "7": its key must be its row's`,
		},
		{"a value its schema cannot read", ordersTopic, key, func(*testing.T) []byte { return []byte{0, 0, 0, 0, ordersValueV1, 0xff} }, "has a value its schema cannot read"},
	} {
		t.Run(test.name, func(t *testing.T) {
			subjects.ids["payments-key"] = nil
			d := &Decoder{Schemas: registry, Subjects: subjects}
			_, _, err := decodeRecord(t, d, test.topic, 5, test.key(t), test.value(t))
			if !errors.Is(err, ErrUndecodable) || !strings.Contains(err.Error(), test.want) || !strings.Contains(err.Error(), "the message at partition 1, offset 5") {
				t.Errorf("DecodeRecord() = %v, want ErrUndecodable at partition 1, offset 5 with %q", err, test.want)
			}
		})
	}
}

// The key's fields must be the value's, landing alike.
func TestACustomTopicsKeyIsItsValuesFields(t *testing.T) {
	for _, test := range []struct{ key, want string }{
		{`{"type": "record", "name": "K", "fields": [{"name": "order_id", "type": "long"}]}`, "the key's field order_id is not the value's"},
		{`{"type": "record", "name": "K", "fields": [{"name": "id", "type": "string"}]}`, "the key's field id lands as TEXT, and the value's as NUMBER(38,0)"},
		{`{"type": "record", "name": "K", "fields": []}`, "the key's record has no fields"},
	} {
		if _, err := recordTableOf(avro.MustParse(test.key), ordersV1); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("recordTableOf(%s) = %v, want %q", test.key, err, test.want)
		}
	}
	if _, err := recordTableOf(ordersKey, avro.MustParse(`"string"`)); err == nil || !strings.Contains(err.Error(), "the value schema is no Avro record") {
		t.Errorf("recordTableOf(a string value) = %v", err)
	}
}

// The topic's latest schemas that make no table are no message's fault,
// which skipping would only lose: the table lands again once a later value
// version can.
func TestACustomTopicsLatestSchemasThatCannotLandAreNoMessage(t *testing.T) {
	registry, subjects := ordersRegistry()
	const withoutKey, fixed = 16, 17
	registry[withoutKey] = avro.MustParse(`{"type": "record", "name": "Order", "namespace": "shop", "fields": [{"name": "total", "type": "double"}]}`)
	registry[fixed] = ordersV2
	subjects.ids[ordersValSubj] = []uint32{ordersValueV1, withoutKey}
	d := &Decoder{Schemas: registry, Subjects: subjects}
	key := encode(t, ordersKeyID, ordersKey, orderKey{ID: 7})
	value := encode(t, ordersValueV1, ordersV1, orderV1{ID: 7, Total: 2})
	for _, value := range [][]byte{value, nil} {
		_, _, err := decodeRecord(t, d, ordersTopic, 5, key, value)
		want := "the latest versions of orders-key and orders-value cannot land: the key's field id is not the value's. Register a version of orders-value the table can land"
		if !errors.Is(err, ErrSchemasUnlandable) || errors.Is(err, ErrUndecodable) || !strings.Contains(err.Error(), want) {
			t.Errorf("DecodeRecord(a message, value %t) = %v, want ErrSchemasUnlandable with %q", value != nil, err, want)
		}
	}
	// A message of an earlier key version is not to blame either, while
	// the latest versions do not land together.
	subjects.ids[ordersKeySubj] = []uint32{stringKeyID, ordersKeyID}
	d.ForgetSubjects(ordersTopic)
	older := encode(t, stringKeyID, avro.MustParse(`"string"`), "7")
	if _, _, err := decodeRecord(t, d, ordersTopic, 6, older, value); !errors.Is(err, ErrSchemasUnlandable) || errors.Is(err, ErrUndecodable) {
		t.Errorf("DecodeRecord(an earlier key version) = %v, want ErrSchemasUnlandable", err)
	}
	subjects.ids[ordersValSubj] = append(subjects.ids[ordersValSubj], fixed)
	d.ForgetSubjects(ordersTopic)
	change, ok, err := decodeRecord(t, d, ordersTopic, 5, key, value)
	if err != nil || !ok || rowTexts(t, change)["NOTE"] != defaultNote {
		t.Errorf("DecodeRecord() once the value schema can land = %+v, %t, %v", change, ok, err)
	}
}
