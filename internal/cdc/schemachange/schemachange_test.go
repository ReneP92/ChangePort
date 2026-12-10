package schemachange

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/hamba/avro/v2"
)

// probe is testdata/probe.json: a table changed one ALTER TABLE at a time on
// kind, with a row inserted after each change, and the row record and key its
// source registered for that row, with the registry's own verdicts on each
// new version.
type probe struct {
	Steps []probeStep `json:"steps"`
}

type probeStep struct {
	Name         string          `json:"name"`
	SQL          string          `json:"sql"`
	ValueVersion int             `json:"valueVersion"`
	Value        json.RawMessage `json:"value"`
	KeyVersion   int             `json:"keyVersion"`
	Key          json.RawMessage `json:"key"`
	Registry     struct {
		Value *verdicts `json:"value"`
		Key   *verdicts `json:"key"`
	} `json:"registry"`
}

type verdicts struct {
	Backward bool `json:"backward"`
	Forward  bool `json:"forward"`
}

func loadProbe(t *testing.T) []probeStep {
	t.Helper()
	raw, err := os.ReadFile("testdata/probe.json")
	if err != nil {
		t.Fatal(err)
	}
	var p probe
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	return p.Steps
}

func parse(t *testing.T, schema string) *avro.RecordSchema {
	t.Helper()
	record, err := Parse(schema)
	if err != nil {
		t.Fatalf("Parse(%s): %v", schema, err)
	}
	return record
}

// summary is a change as the tests compare it.
func summary(c Change) string {
	s := string(c.Kind) + " " + c.Column
	if c.NewColumn != "" {
		s += " to " + c.NewColumn
	}
	if c.From != "" || c.To != "" {
		s += " (" + c.From + " -> " + c.To + ")"
	}
	return s + " " + c.Severity.String()
}

func summaries(r Result) []string {
	var out []string
	for _, c := range r.Changes {
		out = append(out, summary(c))
	}
	return out
}

// TestProbe classifies each change the probe made to its table, as its
// source registered it.
func TestProbe(t *testing.T) {
	want := map[string]struct {
		value, key []string
		severity   Severity
	}{
		"01-add-nullable-column":              {value: []string{"ColumnAdded extra ( -> string or null) safe"}, severity: Safe},
		"02-add-not-null-column-with-default": {value: []string{"ColumnAdded flag ( -> boolean) safe"}, severity: Safe},
		"03-widen-integer-to-bigint":          {value: []string{"TypeChanged qty (int or null -> long or null) breaking"}, severity: Breaking},
		"04-numeric-more-digits":              {value: []string{"PrecisionChanged price (decimal(10,2) or null -> decimal(12,2) or null) safe"}, severity: Safe},
		"05-numeric-other-scale":              {value: []string{"ScaleChanged price (decimal(12,2) or null -> decimal(12,4) or null) dangerous"}, severity: Dangerous},
		"06-longer-varchar":                   {severity: Safe},
		"07-drop-not-null":                    {value: []string{"NullAllowed name (string -> string or null) caution"}, severity: Caution},
		"08-set-not-null":                     {value: []string{"NullForbidden note (string or null -> string) caution"}, severity: Caution},
		"09-rename-column":                    {value: []string{"ColumnRenamed status to state (string or null -> string or null) dangerous"}, severity: Dangerous},
		"10-drop-nullable-column":             {value: []string{"ColumnDropped extra (string or null -> ) safe"}, severity: Safe},
		"11-drop-not-null-column":             {value: []string{"ColumnDropped note (string -> ) breaking"}, severity: Breaking},
		"12-change-type-bigint-to-text":       {value: []string{"TypeChanged qty (long or null -> string or null) dangerous"}, severity: Dangerous},
		"13-change-primary-key": {
			value:    []string{"NullForbidden code (string or null -> string) caution"},
			key:      []string{"ColumnAdded code ( -> string) dangerous"},
			severity: Dangerous,
		},
	}
	steps := loadProbe(t)
	if len(steps) != len(want)+1 {
		t.Fatalf("the probe has %d steps, the test expects %d", len(steps), len(want)+1)
	}
	for i := 1; i < len(steps); i++ {
		before, after := steps[i-1], steps[i]
		t.Run(after.Name, func(t *testing.T) {
			w, ok := want[after.Name]
			if !ok {
				t.Fatalf("no expectation for step %s (%s)", after.Name, after.SQL)
			}
			value := Compare(parse(t, string(before.Value)), parse(t, string(after.Value)))
			key := CompareKey(parse(t, string(before.Key)), parse(t, string(after.Key)))
			if got := summaries(value); !slices.Equal(got, w.value) {
				t.Errorf("value changes = %q, want %q", got, w.value)
			}
			if got := summaries(key); !slices.Equal(got, w.key) {
				t.Errorf("key changes = %q, want %q", got, w.key)
			}
			if got := max(value.Severity(), key.Severity()); got != w.severity {
				t.Errorf("severity = %s, want %s", got, w.severity)
			}
			for part, pair := range map[string]struct {
				result   Result
				registry *verdicts
				before   int
				after    int
			}{
				"value": {value, after.Registry.Value, before.ValueVersion, after.ValueVersion},
				"key":   {key, after.Registry.Key, before.KeyVersion, after.KeyVersion},
			} {
				if pair.before == pair.after {
					if len(pair.result.Changes) > 0 {
						t.Errorf("the %s's version stayed %d, but it has changes %q", part, pair.after, summaries(pair.result))
					}
					continue
				}
				if pair.registry == nil {
					t.Fatalf("the probe has no registry verdicts on the %s's new version", part)
				}
				got := verdicts{Backward: pair.result.Backward, Forward: pair.result.Forward}
				if got != *pair.registry {
					t.Errorf("%s verdicts = %+v, the registry's = %+v", part, got, *pair.registry)
				}
			}
		})
	}
}

// rowRecord is a Debezium row record of one column besides the key, id.
func rowRecord(f string) string {
	return `{"type":"record","name":"Value","namespace":"src.public.t","fields":[{"name":"id","type":"long"},` + f + `]}`
}

func TestClassify(t *testing.T) {
	const (
		decimal    = `{"type":"bytes","connect.version":1,"connect.parameters":{"scale":"2","connect.decimal.precision":"12"},"connect.name":"org.apache.kafka.connect.data.Decimal","logicalType":"decimal","precision":12,"scale":2}`
		narrower   = `{"type":"bytes","connect.version":1,"connect.parameters":{"scale":"2","connect.decimal.precision":"10"},"connect.name":"org.apache.kafka.connect.data.Decimal","logicalType":"decimal","precision":10,"scale":2}`
		micros     = `{"type":"long","connect.version":1,"connect.name":"io.debezium.time.MicroTimestamp"}`
		millis     = `{"type":"long","connect.version":1,"connect.name":"io.debezium.time.Timestamp"}`
		smallint   = `{"type":"int","connect.type":"int16"}`
		timeMillis = `{"type":"int","connect.version":1,"connect.name":"io.debezium.time.Time"}`
		timeMicros = `{"type":"long","connect.version":1,"connect.name":"io.debezium.time.MicroTime"}`
		date       = `{"type":"int","connect.version":1,"connect.name":"io.debezium.time.Date"}`
		uuid       = `{"type":"string","connect.version":1,"connect.name":"io.debezium.data.Uuid"}`
		// As Debezium writes an unconstrained numeric, where Avro defines
		// the record at its first use and names it after.
		variableScale = `{"type":"record","name":"VariableScaleDecimal","namespace":"io.debezium.data","fields":[{"name":"scale","type":"int"},{"name":"value","type":"bytes"}],"connect.version":1,"connect.name":"io.debezium.data.VariableScaleDecimal"}`
		decimalArray  = `{"type":"array","items":["null",` + decimal + `]}`
		scaledArray   = `{"type":"array","items":["null",{"type":"bytes","connect.version":1,"connect.parameters":{"scale":"4","connect.decimal.precision":"12"},"connect.name":"org.apache.kafka.connect.data.Decimal","logicalType":"decimal","precision":12,"scale":4}]}`
	)
	for name, tc := range map[string]struct {
		before, after string
		want          []string
	}{
		"a column added without a default, which older messages lack": {
			before: rowRecord(`{"name":"a","type":"string"}`),
			after:  rowRecord(`{"name":"a","type":"string"},{"name":"b","type":"string"}`),
			want:   []string{"ColumnAdded b ( -> string) breaking"},
		},
		"a decimal's precision shrunk": {
			before: rowRecord(`{"name":"p","type":["null",` + decimal + `],"default":null}`),
			after:  rowRecord(`{"name":"p","type":["null",` + narrower + `],"default":null}`),
			want:   []string{"PrecisionChanged p (decimal(12,2) or null -> decimal(10,2) or null) caution"},
		},
		"a timestamp's precision changed, which changes its unit": {
			before: rowRecord(`{"name":"ts","type":["null",` + millis + `],"default":null}`),
			after:  rowRecord(`{"name":"ts","type":["null",` + micros + `],"default":null}`),
			want:   []string{"TypeChanged ts (io.debezium.time.Timestamp or null -> io.debezium.time.MicroTimestamp or null) dangerous"},
		},
		"smallint to integer, which Avro already wrote as int": {
			before: rowRecord(`{"name":"n","type":["null",` + smallint + `],"default":null}`),
			after:  rowRecord(`{"name":"n","type":["null","int"],"default":null}`),
			want:   []string{"TypeChanged n (int16 or null -> int or null) safe"},
		},
		"the scale of an array's decimals changed": {
			before: rowRecord(`{"name":"ps","type":["null",` + decimalArray + `],"default":null}`),
			after:  rowRecord(`{"name":"ps","type":["null",` + scaledArray + `],"default":null}`),
			want:   []string{"TypeChanged ps (array of decimal(12,2) or null -> array of decimal(12,4) or null) dangerous"},
		},
		"a NOT NULL column became nullable and wider at once": {
			before: rowRecord(`{"name":"q","type":"int"}`),
			after:  rowRecord(`{"name":"q","type":["null","long"],"default":null}`),
			want:   []string{"TypeChanged q (int -> long or null) breaking"},
		},
		"a default changed": {
			before: rowRecord(`{"name":"f","type":{"type":"boolean","connect.default":false},"default":false}`),
			after:  rowRecord(`{"name":"f","type":{"type":"boolean","connect.default":true},"default":true}`),
			want:   []string{"DefaultChanged f (boolean -> boolean) safe"},
		},
		"two columns dropped and two added, which is no rename": {
			before: rowRecord(`{"name":"a","type":["null","string"],"default":null},{"name":"b","type":["null","string"],"default":null}`),
			after:  rowRecord(`{"name":"c","type":["null","string"],"default":null},{"name":"d","type":["null","string"],"default":null}`),
			want: []string{
				"ColumnDropped a (string or null -> ) safe", "ColumnDropped b (string or null -> ) safe",
				"ColumnAdded c ( -> string or null) safe", "ColumnAdded d ( -> string or null) safe",
			},
		},
		"time(3) to time(6), which Avro widens from milliseconds to microseconds": {
			before: rowRecord(`{"name":"t","type":["null",` + timeMillis + `],"default":null}`),
			after:  rowRecord(`{"name":"t","type":["null",` + timeMicros + `],"default":null}`),
			want:   []string{"TypeChanged t (io.debezium.time.Time or null -> io.debezium.time.MicroTime or null) dangerous"},
		},
		"date to timestamp, which Avro widens from days to microseconds": {
			before: rowRecord(`{"name":"d","type":["null",` + date + `],"default":null}`),
			after:  rowRecord(`{"name":"d","type":["null",` + micros + `],"default":null}`),
			want:   []string{"TypeChanged d (io.debezium.time.Date or null -> io.debezium.time.MicroTimestamp or null) dangerous"},
		},
		"a decimal's precision grown as its NOT NULL went": {
			before: rowRecord(`{"name":"p","type":` + narrower + `}`),
			after:  rowRecord(`{"name":"p","type":["null",` + decimal + `],"default":null}`),
			want:   []string{"PrecisionChanged p (decimal(10,2) -> decimal(12,2) or null) caution"},
		},
		"the precision of an array's decimals grown": {
			before: rowRecord(`{"name":"ps","type":["null",{"type":"array","items":["null",` + narrower + `]}],"default":null}`),
			after:  rowRecord(`{"name":"ps","type":["null",` + decimalArray + `],"default":null}`),
			want:   []string{"TypeChanged ps (array of decimal(10,2) or null -> array of decimal(12,2) or null) safe"},
		},
		"text to uuid, which writes the same text": {
			before: rowRecord(`{"name":"u","type":["null","string"],"default":null}`),
			after:  rowRecord(`{"name":"u","type":["null",` + uuid + `],"default":null}`),
			want:   []string{"TypeChanged u (string or null -> io.debezium.data.Uuid or null) safe"},
		},
		"SET NOT NULL and integer to bigint at once": {
			before: rowRecord(`{"name":"q","type":["null","int"],"default":null}`),
			after:  rowRecord(`{"name":"q","type":"long"}`),
			want:   []string{"TypeChanged q (int or null -> long) breaking"},
		},
		"an Avro enum gained a symbol, which its name alone doesn't show": {
			before: rowRecord(`{"name":"e","type":{"type":"enum","name":"Mood","symbols":["sad","ok"]}}`),
			after:  rowRecord(`{"name":"e","type":{"type":"enum","name":"Mood","symbols":["sad","ok","happy"]}}`),
			want:   []string{"TypeChanged e (src.public.t.Mood -> src.public.t.Mood) breaking"},
		},
		"the first of two columns of a named type dropped, which defines the type in the other": {
			before: rowRecord(`{"name":"a","type":["null",` + variableScale + `],"default":null},` +
				`{"name":"b","type":["null","io.debezium.data.VariableScaleDecimal"],"default":null}`),
			after: rowRecord(`{"name":"b","type":["null",` + variableScale + `],"default":null}`),
			want:  []string{"ColumnDropped a (io.debezium.data.VariableScaleDecimal or null -> ) safe"},
		},
		"the first of two columns of a named type dropped, inside arrays": {
			before: rowRecord(`{"name":"a","type":["null",{"type":"array","items":["null",` + variableScale + `]}],"default":null},` +
				`{"name":"b","type":["null",{"type":"array","items":["null","io.debezium.data.VariableScaleDecimal"]}],"default":null}`),
			after: rowRecord(`{"name":"b","type":["null",{"type":"array","items":["null",` + variableScale + `]}],"default":null}`),
			want:  []string{"ColumnDropped a (array of io.debezium.data.VariableScaleDecimal or null -> ) safe"},
		},
		"a column dropped and another of another type added, which is no rename": {
			before: rowRecord(`{"name":"a","type":["null","string"],"default":null}`),
			after:  rowRecord(`{"name":"b","type":["null","long"],"default":null}`),
			want:   []string{"ColumnDropped a (string or null -> ) safe", "ColumnAdded b ( -> long or null) safe"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := summaries(Compare(parse(t, tc.before), parse(t, tc.after)))
			if !slices.Equal(got, tc.want) {
				t.Errorf("changes = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestEveryKeyChangeIsDangerous(t *testing.T) {
	key := func(fields string) *avro.RecordSchema {
		return parse(t, `{"type":"record","name":"Key","namespace":"src.public.t","fields":[`+fields+`]}`)
	}
	for name, tc := range map[string]struct {
		before, after string
		want          []string
	}{
		"a column left the key": {
			before: `{"name":"id","type":"long"},{"name":"code","type":"string"}`,
			after:  `{"name":"id","type":"long"}`,
			want:   []string{"ColumnDropped code (string -> ) dangerous"},
		},
		"the key's column widened": {
			before: `{"name":"id","type":"int"}`,
			after:  `{"name":"id","type":"long"}`,
			want:   []string{"TypeChanged id (int -> long) dangerous"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := summaries(CompareKey(key(tc.before), key(tc.after)))
			if !slices.Equal(got, tc.want) {
				t.Errorf("changes = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSameSchemaHasNoChanges(t *testing.T) {
	schema := rowRecord(`{"name":"a","type":["null","string"],"default":null}`)
	r := Compare(parse(t, schema), parse(t, schema))
	if len(r.Changes) > 0 || !r.Backward || !r.Forward || r.Severity() != Safe {
		t.Errorf("Compare of a schema with itself = %+v", r)
	}
}

func TestParseRefusesWhatIsNoRecord(t *testing.T) {
	for _, schema := range []string{`"string"`, `{"type":"record"`, ``} {
		if _, err := Parse(schema); err == nil {
			t.Errorf("Parse(%q) accepted it", schema)
		}
	}
	if _, err := Parse(`{"type":"array","items":"int"}`); err == nil || !strings.Contains(err.Error(), "record") {
		t.Errorf("Parse of an array = %v, want an error naming records", err)
	}
}
