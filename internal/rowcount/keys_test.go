package rowcount

import (
	"cmp"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/hamba/avro/v2"

	"github.com/ReneP92/changeport/internal/postgrestest"
)

// keyMessages are the keys of messages that Debezium wrote of real tables,
// of every type of key a source accepts, with the values Postgres has.
type keyMessages struct {
	Name    string          `json:"name"`
	Columns []string        `json:"columns"`
	Types   []string        `json:"types"`
	Schema  json.RawMessage `json:"schema"`
	Rows    []struct {
		Values []string `json:"values"`
		Key    []byte   `json:"key"`
	} `json:"rows"`
}

func TestKeysReadAsPostgresWritesThem(t *testing.T) {
	postgrestest.Require(t)
	data, err := os.ReadFile("testdata/keys.json")
	if err != nil {
		t.Fatal(err)
	}
	var tables []keyMessages
	if err := json.Unmarshal(data, &tables); err != nil {
		t.Fatal(err)
	}
	certs := postgrestest.NewPKI(t)
	conn, err := postgrestest.Connect(t.Context(), postgrestest.Start(t, postgrestest.Newest, certs), certs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	var types []string
	for _, table := range tables {
		schema, err := avro.ParseBytes(table.Schema)
		if err != nil {
			t.Fatal(err)
		}
		var shape TableShape
		for i, column := range table.Columns {
			shape.Key = append(shape.Key, KeyColumn{Name: column, Type: table.Types[i]})
		}
		types = append(types, table.Types...)
		var fields []string
		for _, field := range schema.(*avro.RecordSchema).Fields() {
			fields = append(fields, field.Name())
		}
		for _, message := range table.Rows {
			var row map[string]any
			if err := avro.Unmarshal(schema, message.Key, &row); err != nil {
				t.Fatal(err)
			}
			key, err := KeyOf(shape, fields, row)
			if err != nil {
				t.Errorf("%s %q: %v", table.Name, message.Values, err)
				continue
			}
			for i, text := range key {
				var same bool
				if err := conn.QueryRow(t.Context(), "SELECT $1::text::pg_catalog."+table.Types[i]+" = $2::text::pg_catalog."+table.Types[i], text, message.Values[i]).Scan(&same); err != nil || !same {
					t.Errorf("%s: %q is read as %q, %v", table.Name, message.Values[i], text, err)
				}
			}
		}
	}
	slices.Sort(types)
	if want := []string{"bpchar", "date", "int2", "int4", "int8", "numeric", "text", "uuid", "varchar"}; !slices.Equal(slices.Compact(types), want) {
		t.Errorf("the messages have keys of %v, want %v", slices.Compact(types), want)
	}
}

func TestAnotherKeyIsAChangedTable(t *testing.T) {
	shape := TableShape{Key: []KeyColumn{{Name: "Order id", Type: "int4"}, {Name: "line", Type: "int4"}}}
	row := map[string]any{"Order_id": 1, "line": 2, "note": 3}
	if key, err := KeyOf(shape, []string{"Order_id", "line"}, row); err != nil || !slices.Equal(key, Key{"1", "2"}) {
		t.Errorf("the key is %v, %v", key, err)
	}
	for _, fields := range [][]string{{"Order_id"}, {"line", "Order_id"}, {"Order_id", "note"}, {"Order_id", "line", "note"}} {
		if key, err := KeyOf(shape, fields, row); !errors.Is(err, ErrTableChanged) {
			t.Errorf("a message keyed by %v gives %v, %v, want %v", fields, key, err, ErrTableChanged)
		}
	}
	shape.Key[1].Type = "uuid"
	if key, err := KeyOf(shape, []string{"Order_id", "line"}, row); !errors.Is(err, ErrTableChanged) {
		t.Errorf("a message with a number for a uuid gives %v, %v, want %v", key, err, ErrTableChanged)
	}
}

func TestOrderIsPostgress(t *testing.T) {
	for kind, rising := range map[string][]string{
		"int8":    {"-9223372036854775808", "-10", "-9", "0", "9", "10", "9223372036854775807"},
		"numeric": {"-100.5", "-20", "0.00001", "0.5", "3.14159265358979323846264338327950288419716939", "12345678901234567890123456789012345678901234567890", "NaN"},
		"uuid":    {"00000000-0000-0000-0000-00000000000f", "0fffffff-0000-0000-0000-000000000000", "a0000000-0000-0000-0000-000000000000"},
		"date":    {"-infinity", "4713-01-01 BC", "0044-03-15 BC", "0001-01-01", "0999-12-31", "2026-12-31", "12026-01-01", "infinity"},
	} {
		order, ok := OrderOf([]KeyColumn{{Name: "k", Type: kind}})
		if !ok {
			t.Errorf("%s has no order", kind)
			continue
		}
		for i := range rising {
			for j := range rising {
				if got, err := order.Compare(rising[i], rising[j]); err != nil || got != cmp.Compare(i, j) {
					t.Errorf("%s: %s and %s compare as %d, %v", kind, rising[i], rising[j], got, err)
				}
			}
		}
		if _, err := order.Compare("x", rising[0]); kind != "uuid" && err == nil {
			t.Errorf("%s: a text compares", kind)
		}
	}
}
