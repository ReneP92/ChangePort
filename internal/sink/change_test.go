package sink

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kgo"
)

// schemas is a registry of the schemas a test gives, by ID.
type schemas map[uint32]avro.Schema

func (s schemas) Schema(_ context.Context, id uint32) (avro.Schema, error) {
	schema, ok := s[id]
	if !ok {
		return nil, fmt.Errorf("no schema %d", id)
	}
	return schema, nil
}

// captured are the messages of testdata/debezium-types.json, with a
// registry of their schemas: the captured value schema and the key's,
// which the capture left out, under the IDs the messages name.
type captured struct {
	registry schemas
	messages []capturedMessage
}

type capturedMessage struct {
	Offset int64  `json:"offset"`
	Key    string `json:"key"`
	Value  string `json:"value"`
	// Unavailable is its header __debezium.unavailable.after, "" for none.
	Unavailable string `json:"unavailable"`
}

func (m capturedMessage) headers() []kgo.RecordHeader {
	if m.Unavailable == "" {
		return nil
	}
	return []kgo.RecordHeader{{Key: unavailableHeader, Value: []byte(m.Unavailable)}}
}

func loadCaptured(t *testing.T) captured {
	t.Helper()
	raw, err := os.ReadFile("../snowflake/testdata/debezium-types.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		References []struct {
			Subject string          `json:"subject"`
			Schema  json.RawMessage `json:"schema"`
		} `json:"references"`
		Envelope json.RawMessage   `json:"envelope"`
		Messages []capturedMessage `json:"messages"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	cache := &avro.SchemaCache{}
	for _, reference := range file.References {
		if _, err := avro.ParseBytesWithCache(reference.Schema, "", cache); err != nil {
			t.Fatalf("schema %s: %v", reference.Subject, err)
		}
	}
	envelope, err := avro.ParseBytesWithCache(file.Envelope, "", cache)
	if err != nil {
		t.Fatal(err)
	}
	key := avro.MustParse(`{"type": "record", "name": "Key", "namespace": "types_7031.public.spike_types", "fields": [{"name": "id", "type": "int"}]}`)
	c := captured{registry: schemas{}, messages: file.Messages}
	for _, message := range file.Messages {
		k, v := decodeBase64(t, message.Key), decodeBase64(t, message.Value)
		c.registry[binary.BigEndian.Uint32(k[1:5])] = key
		if v != nil {
			c.registry[binary.BigEndian.Uint32(v[1:5])] = envelope
		}
	}
	return c
}

func decodeBase64(t *testing.T, s string) []byte {
	t.Helper()
	if s == "" {
		return nil
	}
	data, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// changes decodes the captured messages.
func (c captured) changes(t *testing.T) []Change {
	t.Helper()
	decoder := &Decoder{Schemas: c.registry}
	var changes []Change
	for _, message := range c.messages {
		change, ok, err := decoder.Decode(t.Context(), Place{Offset: message.Offset}, decodeBase64(t, message.Key), decodeBase64(t, message.Value), message.headers())
		if err != nil {
			t.Fatalf("offset %d: %v", message.Offset, err)
		}
		if ok {
			changes = append(changes, change)
		}
	}
	return changes
}

func TestDecodeDebeziumsChanges(t *testing.T) {
	changes := loadCaptured(t).changes(t)
	var got []string
	for _, change := range changes {
		got = append(got, fmt.Sprintf("%d %c id=%v", change.Offset, change.Op, change.Row["id"]))
		// A row a snapshot read is none's change.
		if (change.XID == 0) != (change.Op == OpRead) {
			t.Errorf("offset %d, %c, is of the transaction %d", change.Offset, change.Op, change.XID)
		}
	}
	if at := changes[5].CommittedAt.Format(time.RFC3339Nano); at != "2026-11-28T17:39:35.643838Z" || changes[5].XID != 3621 {
		t.Errorf("the update is of the transaction %d, which committed at %s", changes[5].XID, at)
	}
	// The snapshot's rows, an update, a delete with its tombstone, which
	// is no change, and an insert.
	want := "0 r id=1, 1 r id=2, 2 r id=4, 3 r id=5, 4 r id=6, 6 u id=1, 7 d id=2, 9 c id=3"
	if strings.Join(got, ", ") != want {
		t.Errorf("changes %s\nwant %s", strings.Join(got, ", "), want)
	}
	table := changes[0].Table
	if len(table.Columns) != 40 || table.Columns[0].Name != "ID" || len(table.Key) != 1 || table.Key[0] != 0 {
		t.Errorf("table of %d columns, key %v", len(table.Columns), table.Key)
	}
	// One table for the changes of one schema.
	for _, change := range changes {
		if change.Table != table {
			t.Errorf("offset %d has a table of its own", change.Offset)
		}
	}
}

func TestDecodeRefusesWhatIsNoChange(t *testing.T) {
	c := loadCaptured(t)
	decoder := &Decoder{Schemas: c.registry}
	value := decodeBase64(t, c.messages[0].Value)
	key := decodeBase64(t, c.messages[0].Key)
	unreadable := []kgo.RecordHeader{{Key: unavailableHeader, Value: []byte("big")}}
	for name, message := range map[string]struct {
		key, value []byte
		headers    []kgo.RecordHeader
	}{
		"JSON":                 {nil, []byte(`{"id": 1}`), nil},
		"cut short":            {key, value[:40], nil},
		"a key of no schema":   {[]byte{0, 0, 0, 0, 9, 2}, value, nil},
		"a value of no schema": {nil, []byte{0, 0, 0, 0, 9, 2}, nil},
		"an unreadable header": {key, value, unreadable},
	} {
		_, _, err := decoder.Decode(t.Context(), Place{}, message.key, message.value, message.headers)
		if err == nil {
			t.Errorf("%s: decoded", name)
		}
		if name != "a key of no schema" && name != "a value of no schema" && !errors.Is(err, ErrUndecodable) {
			t.Errorf("%s: %v, want it undecodable", name, err)
		}
	}
}

// texts writes rows as their IDs, offsets, deleted marks and the columns
// they leave unchanged.
func texts(rows []Row) string {
	var lines []string
	for _, row := range rows {
		lines = append(lines, fmt.Sprintf("%s @%d deleted=%t unchanged=%v", *row.Texts[0], row.Offset, row.Deleted, row.Unchanged))
	}
	return strings.Join(lines, "\n")
}

func TestFoldKeepsEachKeysLatestChange(t *testing.T) {
	changes := loadCaptured(t).changes(t)
	table := changes[0].Table
	big := columnIndex(t, table, "big")

	// Row 5's year is outside Snowflake's, which stops the table.
	if _, err := Fold(table, changes); err == nil || err.Error() != "the change at offset 3: column TS3: the year -4712 is outside Snowflake's, 1 to 9999" {
		t.Fatalf("Fold() = %v, want row 5's year refused", err)
	}
	changes = append(changes[:3:3], changes[4:]...)
	rows, err := Fold(table, changes)
	if err != nil {
		t.Fatal(err)
	}
	// Row 1's update did not log its large value, which its snapshot row
	// gives; row 2's delete keeps the snapshot's values.
	want := "1 @6 deleted=false unchanged=[]\n2 @7 deleted=true unchanged=[]\n4 @2 deleted=false unchanged=[]\n" +
		"6 @4 deleted=false unchanged=[]\n3 @9 deleted=false unchanged=[]"
	if got := texts(rows); got != want {
		t.Fatalf("rows\n%s\nwant\n%s", got, want)
	}
	if text := rows[0].Texts[big]; text == nil || len(*text) < 1000 {
		t.Errorf("row 1's large value is not its snapshot's")
	}
	if i4 := rows[0].Texts[columnIndex(t, table, "i4")]; i4 == nil || *i4 != "2147483646" {
		t.Errorf("row 1's i4 is %v, want the update's", *i4)
	}

	// Without the earlier changes, the update leaves the large value as the
	// warehouse has it, and the delete every column but the key.
	rows, err = Fold(table, changes[4:6])
	if err != nil {
		t.Fatal(err)
	}
	others := make([]string, 0, len(table.Columns)-1)
	for _, column := range table.Columns[1:] {
		others = append(others, column.Name)
	}
	want = fmt.Sprintf("1 @6 deleted=false unchanged=[BIG]\n2 @7 deleted=true unchanged=%v", others)
	if got := texts(rows); got != want {
		t.Errorf("rows\n%s\nwant\n%s", got, want)
	}
	if rows[0].Texts[big] != nil {
		t.Errorf("the unchanged large value has a text")
	}
}

func columnIndex(t *testing.T, table *Table, field string) int {
	t.Helper()
	for i, f := range table.Fields {
		if f == field {
			return i
		}
	}
	t.Fatalf("no column %s", field)
	return -1
}

// Debezium has no placeholder for a large value of most types: null, or an
// empty value, stands for it, which a row may have as well. So the header
// alone tells, also of a text that reads like the placeholder.
func TestFoldTakesTheHeadersWordForWhatPostgresDidNotSend(t *testing.T) {
	table := textTable(t)
	first := textChange(1, 1, OpCreate, "a")
	nulled := textChange(2, 1, OpUpdate, nil)
	nulled.Row["note"] = nil
	unsent := nulled
	unsent.Offset, unsent.Unsent = 3, []string{"note"}
	for _, test := range []struct {
		what    string
		changes []Change
		want    string
	}{
		{"a null", []Change{first, nulled}, "null"},
		{"an unsent value after one the batch has", []Change{first, unsent}, "a"},
		{"an unsent value after a null", []Change{first, nulled, unsent}, "null"},
		{"an unsent value alone", []Change{unsent}, "unchanged"},
		{"the placeholder's text", []Change{textChange(1, 1, OpUpdate, "__debezium_unavailable_value")}, "__debezium_unavailable_value"},
	} {
		got := "null"
		if row := fold(t, table, test.changes)[0]; len(row.Unchanged) > 0 {
			got = "unchanged"
		} else if row.Texts[1] != nil {
			got = *row.Texts[1]
		}
		if got != test.want {
			t.Errorf("%s lands as %s, want %s", test.what, got, test.want)
		}
	}
}

// A batch holds the changes of every version of a table's schema that lands
// alike; each change's values are read as its own version's schema has
// them, as a column made optional comes wrapped in its union's branch.
func TestFoldReadsEachChangeAsItsSchemaHasIt(t *testing.T) {
	key := avro.MustParse(`{"type": "record", "name": "Key", "namespace": "s.public.t", "fields": [{"name": "id", "type": "int"}]}`)
	version := func(column string) (*Table, avro.Schema) {
		row := `{"type": "record", "name": "Value", "namespace": "s.public.t", "fields": [{"name": "id", "type": "int"}, {"name": "c", "type": ` + column + `}]}`
		envelope := avro.MustParse(`{"type": "record", "name": "Envelope", "namespace": "s.public.t", "fields": [{"name": "after", "type": ["null", ` + row + `]}]}`)
		table, err := tableOf(key, envelope)
		if err != nil {
			t.Fatal(err)
		}
		return table, avro.MustParse(row)
	}
	change := func(offset int64, table *Table, row avro.Schema, values map[string]any) Change {
		data, err := avro.Marshal(row, values)
		if err != nil {
			t.Fatal(err)
		}
		var decoded map[string]any
		if err := avro.Unmarshal(row, data, &decoded); err != nil {
			t.Fatal(err)
		}
		return Change{Offset: offset, Op: OpUpdate, Row: decoded, Table: table}
	}
	for _, c := range []struct {
		what          string
		before, after string
		first, second any
		want1, want2  string
	}{
		{"an int[] made nullable", `{"type": "array", "items": "int"}`, `["null", {"type": "array", "items": "int"}]`, []any{1, 2}, map[string]any{"array": []any{3}}, "[1,2]", "[3]"},
		{
			"a timestamp(3) made timestamp(6)",
			`{"type": "long", "connect.name": "io.debezium.time.Timestamp"}`, `{"type": "long", "connect.name": "io.debezium.time.MicroTimestamp"}`,
			int64(1000), int64(2000000), "1970-01-01 00:00:01.000000", "1970-01-01 00:00:02.000000",
		},
		{
			"a record made optional",
			`{"type": "record", "name": "Address", "fields": [{"name": "city", "type": "string"}]}`, `["null", {"type": "record", "name": "Address", "fields": [{"name": "city", "type": "string"}]}]`,
			map[string]any{"city": "Oslo"},
			map[string]any{"s.public.t.Address": map[string]any{"city": "Bergen"}},
			`{"city":"Oslo"}`, `{"city":"Bergen"}`,
		},
	} {
		first, firstRow := version(c.before)
		second, secondRow := version(c.after)
		if !first.SameColumns(second) {
			t.Fatalf("%s: the versions land differently, so no batch holds both", c.what)
		}
		rows, err := Fold(first, []Change{
			change(1, first, firstRow, map[string]any{"id": 1, "c": c.first}),
			change(2, second, secondRow, map[string]any{"id": 2, "c": c.second}),
		})
		if err != nil {
			t.Errorf("%s: %v", c.what, err)
			continue
		}
		for i, want := range []string{c.want1, c.want2} {
			if got := rows[i].Texts[1]; got == nil || *got != want {
				t.Errorf("%s: row %d lands as %q, want %q", c.what, i+1, deref(got), want)
			}
		}
	}
}

func deref(text *string) string {
	if text == nil {
		return "<null>"
	}
	return *text
}
