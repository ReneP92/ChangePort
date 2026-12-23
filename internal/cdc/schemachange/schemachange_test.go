package schemachange

import (
	"encoding/json"
	"math/big"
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
			want:   []string{"ValuesChanged Mood (src.public.t.Mood -> src.public.t.Mood) caution"},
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

// valueOf is a value a customer's own program writes, of these fields.
func valueOf(fields string) string {
	return `{"type":"record","name":"Order","namespace":"shop","fields":[` + fields + `]}`
}

// The schemas of customers' own programs hold what Debezium never writes:
// records and enums of their own, defaults other than null, and aliases.
// Each of these passes the registry's FULL_TRANSITIVE but the ones that say
// they do not.
func TestCustomSchemas(t *testing.T) {
	money := func(scale string) string {
		return `{"type":"bytes","logicalType":"decimal","precision":12,"scale":` + scale + `}`
	}
	line := func(name, scale string) string {
		return `{"type":"record","name":"` + name + `","fields":[{"name":"price","type":` + money(scale) + `}]}`
	}
	status := func(symbols string, more string) string {
		return `{"name":"status","type":{"type":"enum","name":"Status","symbols":[` + symbols + `]` + more + `}}`
	}
	parties := func(doc, more string) string {
		return `{"name":"by"` + doc + `,"type":[` +
			`{"type":"record","name":"Party","namespace":"person","fields":[{"name":"born","type":"int"}]},` +
			`{"type":"record","name":"Party","namespace":"company","fields":[{"name":"vat","type":"string"}` + more + `]}]}`
	}
	const scaled = "A consumer on a fixed schema, as with classes generated from it, can read field Line.price's values without an error, but 100 times too large on the previous schema, such as 6.5000 as 650.00, and 100 times too small on the new one, such as 6.50 as 0.0650."
	long := strings.Repeat("a", 150)
	for name, tc := range map[string]struct {
		before, after string
		want          []string
		described     string
		refused       bool
	}{
		"a rename whose fields have defaults of their own": {
			before:    `{"name":"status","type":"string","default":""}`,
			after:     `{"name":"state","type":"string","default":"new"}`,
			want:      []string{"ColumnRenamed status to state (string -> string) dangerous"},
			described: `field status looks renamed to state. Consumers read field status as its default, "", in new messages, and field state as its default, "new", in older ones.`,
		},
		"a rename whose fields default to a record": {
			before:    `{"name":"a","type":{"type":"record","name":"Point","fields":[{"name":"x","type":"int"}]},"default":{"x":1}}`,
			after:     `{"name":"b","type":{"type":"record","name":"Point","fields":[{"name":"x","type":"int"}]},"default":{"x":1}}`,
			want:      []string{"ColumnRenamed a to b (shop.Point -> shop.Point) dangerous"},
			described: "field a looks renamed to b. Consumers read field a as its default in new messages, and field b as its default in older ones.",
		},
		"a rename that names the old field as an alias, which the new schema reads right": {
			before:    `{"name":"status","type":["null","string"],"default":null}`,
			after:     `{"name":"state","type":["null","string"],"default":null,"aliases":["status"]}`,
			want:      []string{"ColumnRenamed status to state (string or null -> string or null) dangerous"},
			described: "field status was renamed to state. Consumers still on the previous schema read field status as null in new messages.",
		},
		"a rename by alias of a field without a default": {
			before:    `{"name":"status","type":"string"}`,
			after:     `{"name":"state","type":"string","aliases":["status"]}`,
			want:      []string{"ColumnRenamed status to state (string -> string) breaking"},
			described: "field status was renamed to state. Consumers still on the previous schema fail on new messages.",
			refused:   true,
		},
		"a rename by alias next to other fields dropped and added, with another scale": {
			before: `{"name":"price","type":` + money("2") + `,"default":"\u0000"},{"name":"a","type":["null","string"],"default":null}`,
			after:  `{"name":"amount","type":` + money("4") + `,"default":"\u0000","aliases":["price"]},{"name":"b","type":["null","string"],"default":null},{"name":"c","type":["null","string"],"default":null}`,
			want: []string{
				"ColumnRenamed price to amount (decimal(12,2) -> decimal(12,4)) dangerous", "ScaleChanged amount (decimal(12,2) -> decimal(12,4)) dangerous",
				"ColumnDropped a (string or null -> ) safe", "ColumnAdded b ( -> string or null) safe", "ColumnAdded c ( -> string or null) safe",
			},
		},
		"a rename only the previous schema has a default for": {
			before:    `{"name":"status","type":["null","string"],"default":null}`,
			after:     `{"name":"state","type":["null","string"]}`,
			want:      []string{"ColumnRenamed status to state (string or null -> string or null) dangerous"},
			described: "field status looks renamed to state. Consumers still on the previous schema read field status as null in new messages. Consumers on the new schema fail on older messages, as when they read the topic from the start.",
			refused:   true,
		},
		"the scale of a decimal inside a record": {
			before:    `{"name":"line","type":` + line("Line", "2") + `}`,
			after:     `{"name":"line","type":` + line("Line", "4") + `}`,
			want:      []string{"ScaleChanged Line.price (decimal(12,2) -> decimal(12,4)) dangerous"},
			described: "field Line.price went from decimal(12,2) to decimal(12,4). " + scaled,
		},
		"the scale of a decimal inside an array's records, null or not": {
			before:    `{"name":"lines","type":["null",{"type":"array","items":["null",` + line("Line", "2") + `]}],"default":null}`,
			after:     `{"name":"lines","type":["null",{"type":"array","items":["null",` + line("Line", "4") + `]}],"default":null}`,
			want:      []string{"ScaleChanged Line.price (decimal(12,2) -> decimal(12,4)) dangerous"},
			described: "field Line.price went from decimal(12,2) to decimal(12,4). " + scaled,
		},
		"the scale of a decimal inside a map's records": {
			before: `{"name":"lines","type":{"type":"map","values":` + line("Line", "2") + `}}`,
			after:  `{"name":"lines","type":{"type":"map","values":` + line("Line", "4") + `}}`,
			want:   []string{"ScaleChanged Line.price (decimal(12,2) -> decimal(12,4)) dangerous"},
		},
		"the scale of a decimal inside one of a union's records": {
			before: `{"name":"item","type":["null","string",` + line("Line", "2") + `,` + line("Fee", "2") + `]}`,
			after:  `{"name":"item","type":["null","string",` + line("Line", "2") + `,` + line("Fee", "4") + `]}`,
			want:   []string{"ScaleChanged Fee.price (decimal(12,2) -> decimal(12,4)) dangerous"},
		},
		"a record two fields hold, whose change is one": {
			before: `{"name":"first","type":` + line("Line", "2") + `},{"name":"last","type":"Line"}`,
			after:  `{"name":"first","type":` + line("Line", "4") + `},{"name":"last","type":"Line"}`,
			want:   []string{"ScaleChanged Line.price (decimal(12,2) -> decimal(12,4)) dangerous"},
		},
		"a record that holds itself": {
			before: `{"name":"part","type":{"type":"record","name":"Part","fields":[{"name":"parent","type":["null","Part"],"default":null},{"name":"weight","type":` + money("2") + `}]}}`,
			after:  `{"name":"part","type":{"type":"record","name":"Part","fields":[{"name":"parent","type":["null","Part"],"default":null},{"name":"weight","type":` + money("4") + `}]}}`,
			want:   []string{"ScaleChanged Part.weight (decimal(12,2) -> decimal(12,4)) dangerous"},
		},
		"a rename inside a record that became nullable": {
			before: `{"name":"to","type":{"type":"record","name":"Address","fields":[{"name":"zip","type":"string","default":""}]}}`,
			after:  `{"name":"to","type":["null",{"type":"record","name":"Address","fields":[{"name":"postcode","type":"string","default":""}]}],"default":null}`,
			want: []string{
				"NullAllowed to (shop.Address -> shop.Address or null) caution",
				"ColumnRenamed Address.zip to Address.postcode (string -> string) dangerous",
			},
			refused: true,
		},
		"a record moved to another namespace, which Avro reads by its name": {
			before: `{"name":"to","type":{"type":"record","name":"Address","namespace":"a","fields":[{"name":"zip","type":"string"}]}}`,
			after:  `{"name":"to","type":{"type":"record","name":"Address","namespace":"b","fields":[{"name":"zip","type":"string"}]}}`,
			want:   []string{"TypeChanged to (a.Address -> b.Address) safe"},
		},
		"the scale of a fixed decimal": {
			before: `{"name":"price","type":{"type":"fixed","name":"Money","size":8,"logicalType":"decimal","precision":12,"scale":2}}`,
			after:  `{"name":"price","type":{"type":"fixed","name":"Money","size":8,"logicalType":"decimal","precision":12,"scale":4}}`,
			want:   []string{"ScaleChanged price (decimal(12,2) -> decimal(12,4)) dangerous"},
		},
		"a decimal in bytes to one in a fixed": {
			before:  `{"name":"price","type":` + money("2") + `}`,
			after:   `{"name":"price","type":{"type":"fixed","name":"Money","size":8,"logicalType":"decimal","precision":12,"scale":2}}`,
			want:    []string{"TypeChanged price (decimal(12,2) -> decimal(12,2)) dangerous"},
			refused: true,
		},
		"an enum that gained values, with a default": {
			before:    status(`"UNKNOWN","NEW"`, `,"default":"UNKNOWN"`),
			after:     status(`"UNKNOWN","NEW","SHIPPED","LOST"`, `,"default":"UNKNOWN"`),
			want:      []string{"ValuesChanged Status (shop.Status -> shop.Status) caution"},
			described: "enum Status gained the values SHIPPED and LOST. Consumers still on the previous schema read enum Status's new values as its default, UNKNOWN.",
		},
		"an enum that lost a value and gained one, with a default": {
			before:    status(`"UNKNOWN","NEW"`, `,"default":"UNKNOWN"`),
			after:     status(`"UNKNOWN","OPEN"`, `,"default":"UNKNOWN"`),
			want:      []string{"ValuesChanged Status (shop.Status -> shop.Status) caution"},
			described: "enum Status gained the value OPEN and lost the value NEW. Consumers still on the previous schema read enum Status's new values as its default, UNKNOWN. Consumers on the new schema read the values enum Status lost as its default, UNKNOWN, in older messages.",
		},
		"an enum that gained a value, and lost one, without a default": {
			before:    status(`"NEW"`, ""),
			after:     status(`"OPEN"`, ""),
			want:      []string{"ValuesChanged Status (shop.Status -> shop.Status) caution"},
			described: "enum Status gained the value OPEN and lost the value NEW. Consumers still on the previous schema fail on the first new value of enum Status. Consumers on the new schema fail on an older message with a value enum Status lost.",
			refused:   true,
		},
		"an enum whose values changed places, which Avro reads by name": {
			before: status(`"NEW","OPEN"`, ""),
			after:  status(`"OPEN","NEW"`, ""),
		},
		"an enum that gained more values than a message names": {
			before:    status(`"A"`, `,"default":"A"`),
			after:     status(`"A","B","C","D","E","F","G","H"`, `,"default":"A"`),
			want:      []string{"ValuesChanged Status (shop.Status -> shop.Status) caution"},
			described: "enum Status gained the values B, C, D, E, and 3 more. Consumers still on the previous schema read enum Status's new values as its default, A.",
		},
		"a union of two types that share a name but for their namespace": {
			before: parties("", ""),
			after:  parties(`,"doc":"who pays"`, ""),
		},
		"a field added inside one of two types that share a name": {
			before:    parties("", ""),
			after:     parties("", `,{"name":"country","type":["null","string"],"default":null}`),
			want:      []string{"ColumnAdded Party.country ( -> string or null) safe"},
			described: "field Party.country was added. Consumers on either schema read every message.",
		},
		"a union whose type moved to another namespace": {
			before: `{"name":"by","type":["null",{"type":"record","name":"Party","namespace":"v1","fields":[{"name":"paid","type":` + money("2") + `}]},"string"]}`,
			after:  `{"name":"by","type":["null",{"type":"record","name":"Party","namespace":"v2","fields":[{"name":"paid","type":` + money("4") + `}]},"string"]}`,
			want: []string{
				"TypeChanged by (union of null, v1.Party, string -> union of null, v2.Party, string) safe",
				"ScaleChanged Party.paid (decimal(12,2) -> decimal(12,4)) dangerous",
			},
		},
		"a union whose types changed places, which Avro reads by type": {
			before:    `{"name":"a","type":["null","string","int"]}`,
			after:     `{"name":"a","type":["null","int","string"]}`,
			want:      []string{"TypeChanged a (union of null, string, int -> union of null, int, string) safe"},
			described: "field a went from union of null, string, int to union of null, int, string. Consumers on either schema read every message.",
		},
		"a plain number that became a time the Avro library doesn't know": {
			before: `{"name":"at","type":"long"}`,
			after:  `{"name":"at","type":{"type":"long","logicalType":"timestamp-nanos"}}`,
			want:   []string{"TypeChanged at (long -> timestamp-nanos) dangerous"},
		},
		"only docs and order": {
			before: `{"name":"a","type":"string"},{"name":"b","type":"string"}`,
			after:  `{"name":"b","type":"string","doc":"the b"},{"name":"a","type":"string"}`,
		},
		"bytes to string, which Avro reads as either": {
			before:    `{"name":"a","type":"bytes"}`,
			after:     `{"name":"a","type":"string"}`,
			want:      []string{"TypeChanged a (bytes -> string) dangerous"},
			described: "field a went from bytes to string. Consumers still on the previous schema read field a's new values as bytes, without an error. Consumers on the new schema read field a's older values as string, without an error.",
		},
		"a name longer than a message shows": {
			before:    `{"name":"id","type":"int"}`,
			after:     `{"name":"id","type":"int"},{"name":"` + long + `","type":"int","default":0}`,
			want:      []string{"ColumnAdded " + long + " ( -> int) safe"},
			described: "field " + long[:97] + "... was added. Consumers on either schema read every message.",
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := Compare(parse(t, valueOf(tc.before)), parse(t, valueOf(tc.after)))
			if got := summaries(r); !slices.Equal(got, tc.want) {
				t.Errorf("changes = %q, want %q", got, tc.want)
			}
			if passes := r.Backward && r.Forward; passes == tc.refused {
				t.Errorf("the registry's rules pass it: %v, want %v", passes, !tc.refused)
			}
			if tc.described != "" {
				if got := Describe(r, Fields); got != tc.described {
					t.Errorf("Describe = %q\nwant       %q", got, tc.described)
				}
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

// TestParseResolvesReferences parses a row record that refers to a named
// type the registry keeps as a subject of its own, as Apicurio's converter
// registers Debezium's Point and VariableScaleDecimal.
func TestParseResolvesReferences(t *testing.T) {
	point := `{"type":"record","name":"Point","namespace":"io.debezium.data.geometry","fields":[{"name":"x","type":"double"},{"name":"y","type":"double"}]}`
	record, err := Parse(rowRecord(`{"name":"at","type":["null","io.debezium.data.geometry.Point"],"default":null}`), point)
	if err != nil {
		t.Fatal(err)
	}
	if got := describe(field(record, "at").Type()); got != "io.debezium.data.geometry.Point or null" {
		t.Errorf("the column's type = %q", got)
	}
	if _, err := Parse(rowRecord(`{"name":"at","type":"io.debezium.data.geometry.Point"}`)); err == nil {
		t.Error("Parse without the reference accepted the record")
	}
}

// TestDescribe says what each of the probe's changes did, as the timeline
// shows it.
func TestDescribe(t *testing.T) {
	want := map[string]string{
		"01-add-nullable-column":        "column extra was added. Consumers on either schema read every message.",
		"03-widen-integer-to-bigint":    "column qty went from int to long. Consumers still on the previous schema fail on new messages.",
		"05-numeric-other-scale":        "column price went from decimal(12,2) to decimal(12,4). A consumer on a fixed schema, as with classes generated from it, can read column price's values without an error, but 100 times too large on the previous schema, such as 6.5000 as 650.00, and 100 times too small on the new one, such as 6.50 as 0.0650.",
		"07-drop-not-null":              "column name now allows null. Consumers still on the previous schema fail on the first null in column name.",
		"08-set-not-null":               "column note no longer allows null. Consumers on the new schema fail on an older message with a null in column note.",
		"09-rename-column":              "column status looks renamed to state. Consumers read column status as null in new messages, and column state as null in older ones.",
		"11-drop-not-null-column":       "column note was dropped. Consumers still on the previous schema fail on new messages.",
		"12-change-type-bigint-to-text": "column qty went from long to string. Consumers on either schema fail on the other's messages.",
	}
	steps := loadProbe(t)
	for i := 1; i < len(steps); i++ {
		before, after := steps[i-1], steps[i]
		w, ok := want[after.Name]
		if !ok {
			continue
		}
		if got := Describe(Compare(parse(t, string(before.Value)), parse(t, string(after.Value))), Columns); got != w {
			t.Errorf("%s: Describe = %q, want %q", after.Name, got, w)
		}
	}
	key := Describe(CompareKey(parse(t, string(steps[len(steps)-2].Key)), parse(t, string(steps[len(steps)-1].Key))), Columns)
	if want := "column code joined the key. Each row's changes now go under a new key: consumers that follow rows by key see a row under both keys, and a compacted topic keeps both. Consumers on the new schema fail on older messages, as when they read the topic from the start."; key != want {
		t.Errorf("Describe of the key's change = %q, want %q", key, want)
	}
}

func TestDescribeOtherChanges(t *testing.T) {
	const (
		millis = `{"type":"long","connect.version":1,"connect.name":"io.debezium.time.Timestamp"}`
		micros = `{"type":"long","connect.version":1,"connect.name":"io.debezium.time.MicroTimestamp"}`
	)
	for name, tc := range map[string]struct {
		before, after, want string
	}{
		"a unit changed": {
			before: rowRecord(`{"name":"ts","type":["null",` + millis + `],"default":null}`),
			after:  rowRecord(`{"name":"ts","type":["null",` + micros + `],"default":null}`),
			want: "column ts went from io.debezium.time.Timestamp to io.debezium.time.MicroTimestamp. " +
				"Consumers still on the previous schema read column ts's new values as io.debezium.time.Timestamp, without an error. " +
				"Consumers on the new schema read column ts's older values as io.debezium.time.MicroTimestamp, without an error.",
		},
		"several changes, the worst first": {
			before: rowRecord(`{"name":"a","type":["null","string"],"default":null},{"name":"q","type":"int"}`),
			after:  rowRecord(`{"name":"q","type":"long"},{"name":"b","type":["null","string"],"default":null},{"name":"c","type":"string"}`),
			want: "column q went from int to long, column a was dropped, and columns b and c were added. " +
				"Consumers still on the previous schema fail on new messages. " +
				"Consumers on the new schema fail on older messages, as when they read the topic from the start.",
		},
		"a decimal's scale gone": {
			before: rowRecord(`{"name":"p","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":2}}`),
			after:  rowRecord(`{"name":"p","type":{"type":"bytes","logicalType":"decimal","precision":12}}`),
			want:   "column p went from decimal(12,2) to decimal(12,0). A consumer on a fixed schema, as with classes generated from it, can read column p's values without an error, but 100 times too small on the previous schema, such as 7 as 0.07, and 100 times too large on the new one, such as 6.50 as 650.",
		},
		"more changes than a message names": {
			before: rowRecord(`{"name":"q","type":"int"}`),
			after: rowRecord(`{"name":"q","type":"long"},{"name":"a1","type":["null","string"],"default":null},{"name":"a2","type":["null","string"],"default":null},` +
				`{"name":"a3","type":["null","string"],"default":null},{"name":"a4","type":["null","string"],"default":null},{"name":"a5","type":["null","string"],"default":null},` +
				`{"name":"a6","type":["null","string"],"default":null},{"name":"a7","type":["null","string"],"default":null},{"name":"a8","type":["null","string"],"default":null},` +
				`{"name":"a9","type":["null","string"],"default":null},{"name":"a10","type":["null","string"],"default":null},{"name":"a11","type":["null","string"],"default":null}`),
			want: "column q went from int to long, columns a1, a2, a3, a4, a5, a6, a7, a8, and a9 were added, and 2 more changes. " +
				"Consumers still on the previous schema fail on new messages.",
		},
		"a decimal's scale shrunk": {
			before: rowRecord(`{"name":"p","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":4}}`),
			after:  rowRecord(`{"name":"p","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":2}}`),
			want:   "column p went from decimal(12,4) to decimal(12,2). A consumer on a fixed schema, as with classes generated from it, can read column p's values without an error, but 100 times too small on the previous schema, such as 6.50 as 0.0650, and 100 times too large on the new one, such as 6.5000 as 650.00.",
		},
	} {
		t.Run(name, func(t *testing.T) {
			if got := Describe(Compare(parse(t, tc.before), parse(t, tc.after)), Columns); got != tc.want {
				t.Errorf("Describe = %q\nwant       %q", got, tc.want)
			}
		})
	}
}

// What Describe says of a scale change: hamba/avro, as Java's Avro
// (hack/cdc-schema-test.sh), applies the reader's scale to the integer the
// writer wrote, so a consumer on either schema misreads the other's values.
func TestDecimalScaleMisreadsBothWays(t *testing.T) {
	decimal := func(scale string) avro.Schema {
		return avro.MustParse(`{"type":"record","name":"Value","fields":[{"name":"price","type":` +
			`{"type":"bytes","logicalType":"decimal","precision":12,"scale":` + scale + `}}]}`)
	}
	type row struct {
		Price *big.Rat `avro:"price"`
	}
	for _, c := range []struct{ writer, reader, want string }{
		{writer: "4", reader: "2", want: "650.0000"},
		{writer: "2", reader: "4", want: "0.0650"},
	} {
		writer, reader := decimal(c.writer), decimal(c.reader)
		data, err := avro.Marshal(writer, row{Price: big.NewRat(13, 2)})
		if err != nil {
			t.Fatal(err)
		}
		resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
		if err != nil {
			t.Fatal(err)
		}
		var got row
		if err := avro.Unmarshal(resolved, data, &got); err != nil {
			t.Fatal(err)
		}
		if got := got.Price.FloatString(4); got != c.want {
			t.Errorf("6.5 written at scale %s and read at scale %s is %s, want %s", c.writer, c.reader, got, c.want)
		}
	}
}
