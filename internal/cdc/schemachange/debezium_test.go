package schemachange

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The schemas of a source topic's row, of a table with a column of each
// common Postgres type, as Debezium 3.7.0.Final with Apicurio 3.3.3 wrote
// it on kind (hack/debezium-upgrade-test.sh): its key, and its envelope with
// the schemas that refers to.
const savedEnvelope = "testdata/debezium"

const (
	sourceFile = "references/io.debezium.connector.postgresql.Source.avsc"
	blockFile  = "references/event.block.avsc"
	rowFile    = "references/upgrade_5517.public.upgrade_1wy19s.Value.avsc"
	keyFile    = "key.avsc"
)

// savedWith copies the saved envelope with change made to one of its files,
// such as references/event.block.avsc, and parses it.
func savedWith(t *testing.T, file string, change func(schema map[string]any)) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(savedEnvelope)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, file)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var schema map[string]any
	if err := json.Unmarshal(data, &schema); err != nil {
		t.Fatal(err)
	}
	change(schema)
	if data, err = json.Marshal(schema); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func addField(f map[string]any) func(map[string]any) {
	return func(schema map[string]any) { schema["fields"] = append(schema["fields"].([]any), f) }
}

func editField(name string, edit func(map[string]any) map[string]any) func(map[string]any) {
	return func(schema map[string]any) {
		var fields []any
		for _, f := range schema["fields"].([]any) {
			field := f.(map[string]any)
			if field["name"] == name {
				if field = edit(field); field == nil {
					continue
				}
			}
			fields = append(fields, field)
		}
		schema["fields"] = fields
	}
}

// nonNullType changes the type of a field that may be null, keeping its null.
func nonNullType(name string, change func(any) any) func(map[string]any) {
	return editField(name, func(f map[string]any) map[string]any {
		types := f["type"].([]any)
		for i, t := range types {
			if t != "null" {
				types[i] = change(t)
			}
		}
		return f
	})
}

func upgrade(t *testing.T, after string) ([]string, error) {
	t.Helper()
	before, err := ParseSaved(savedEnvelope)
	if err != nil {
		t.Fatal(err)
	}
	upgraded, err := ParseSaved(after)
	if err != nil {
		t.Fatal(err)
	}
	return CompareUpgrade(before, upgraded)
}

func TestUpgradeToTheSameSchemas(t *testing.T) {
	notes, err := upgrade(t, savedEnvelope)
	if err != nil || len(notes) != 0 {
		t.Errorf("CompareUpgrade of the same envelope = %q, %v, want nothing", notes, err)
	}
}

func TestUpgradesConsumersReadBothWays(t *testing.T) {
	for name, c := range map[string]struct {
		file   string
		change func(map[string]any)
		notes  []string
	}{
		"a field the source block gains, which may be null": {
			file:   sourceFile,
			change: addField(map[string]any{"name": "commit_lsn", "type": []any{"null", "long"}, "default": nil}),
			notes:  []string{"Every message's source block gains the field commit_lsn (long or null)."},
		},
		"a field every message gains, which may be null": {
			file:   "envelope.avsc",
			change: addField(map[string]any{"name": "ts_ps", "type": []any{"null", "long"}, "default": nil}),
			notes:  []string{"Every message gains the field ts_ps (long or null)."},
		},
		"a value Debezium's snapshot field may hold": {
			file: sourceFile,
			change: nonNullType("snapshot", func(t any) any {
				parameters := t.(map[string]any)["connect.parameters"].(map[string]any)
				parameters["allowed"] = parameters["allowed"].(string) + ",blocking"
				return t
			}),
			notes: []string{"The field snapshot of every message's source block may now also be blocking."},
		},
		"a decimal column's precision widened": {
			file: rowFile,
			change: nonNullType("numeric", func(t any) any {
				t.(map[string]any)["precision"] = 12
				return t
			}),
			notes: []string{"Postgres numeric columns went from decimal(10,2) or null to decimal(12,2) or null."},
		},
	} {
		t.Run(name, func(t *testing.T) {
			notes, err := upgrade(t, savedWith(t, c.file, c.change))
			if err != nil || !slices.Equal(notes, c.notes) {
				t.Errorf("CompareUpgrade = %q, %v, want %q", notes, err, c.notes)
			}
		})
	}
}

func TestUpgradesConsumersCannotRead(t *testing.T) {
	for name, c := range map[string]struct {
		file   string
		change func(map[string]any)
		errors []string
	}{
		"a field the source block gains, which may not be null": {
			file:   sourceFile,
			change: addField(map[string]any{"name": "commit_lsn", "type": "long"}),
			errors: []string{"consumers on the new schemas fail on older messages"},
		},
		"a field of the source block of another type": {
			file: sourceFile,
			change: editField("db", func(f map[string]any) map[string]any {
				f["type"] = "long"
				return f
			}),
			errors: []string{"consumers on the new schemas fail on older messages", "consumers still on the previous schemas fail on new messages"},
		},
		"a field of the source block that may be null now": {
			file: sourceFile,
			change: editField("connector", func(f map[string]any) map[string]any {
				f["type"], f["default"] = []any{"string", "null"}, "postgresql"
				return f
			}),
			errors: []string{"consumers still on the previous schemas fail on new messages"},
		},
		"a field the transaction block loses": {
			file:   blockFile,
			change: editField("total_order", func(map[string]any) map[string]any { return nil }),
			errors: []string{"consumers still on the previous schemas fail on new messages"},
		},
		"a field of the source block that Avro reads, but as something else": {
			file: sourceFile,
			change: editField("ts_ms", func(f map[string]any) map[string]any {
				f["type"] = map[string]any{"type": "long", "logicalType": "timestamp-micros"}
				return f
			}),
			errors: []string{"The field ts_ms of every message's source block went from long to timestamp-micros (dangerous)"},
		},
		"a type that Debezium maps another way": {
			file: rowFile,
			change: nonNullType("timestamptz", func(any) any {
				return map[string]any{"type": "long", "connect.version": 1, "connect.name": "io.debezium.time.MicroTimestamp"}
			}),
			errors: []string{
				"Postgres timestamptz columns went from io.debezium.time.ZonedTimestamp or null to io.debezium.time.MicroTimestamp or null (dangerous)",
				"consumers on the new schemas fail on older messages",
			},
		},
		"a decimal column's scale": {
			file: rowFile,
			change: nonNullType("numeric", func(t any) any {
				t.(map[string]any)["scale"] = 3
				return t
			}),
			errors: []string{"Postgres numeric columns went from decimal(10,2) or null to decimal(10,3) or null (dangerous)"},
		},
		"a key column that Avro reads the same": {
			file: keyFile,
			change: editField("uuid", func(f map[string]any) map[string]any {
				f["type"] = "string"
				return f
			}),
			errors: []string{"Postgres uuid key columns went from io.debezium.data.Uuid to string (dangerous)"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := upgrade(t, savedWith(t, c.file, c.change))
			if err == nil {
				t.Fatal("CompareUpgrade: no error")
			}
			for _, want := range c.errors {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("CompareUpgrade: %v, want %q", err, want)
				}
			}
		})
	}
}

func TestParseSavedFollowsItsReferences(t *testing.T) {
	saved, err := ParseSaved(savedEnvelope)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"before", "after", "source", "transaction", "op"} {
		if field(saved.Envelope, f) == nil {
			t.Errorf("the envelope has no field %s", f)
		}
	}
	if row := record(saved.Envelope, "after"); row == nil || field(row, "timestamptz") == nil {
		t.Errorf("the envelope's row has no column timestamptz: %v", row)
	}
	if field(saved.Key, "uuid") == nil {
		t.Errorf("the key has no column uuid: %v", saved.Key)
	}
	if _, err := ParseSaved(savedWith(t, sourceFile, addField(map[string]any{"name": "bad", "type": "nothing"}))); err == nil {
		t.Error("ParseSaved of a reference that does not parse: no error")
	}
}
