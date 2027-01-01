package snowflake

import (
	"crypto/md5"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hamba/avro/v2"
)

// capturedTypes is testdata/debezium-types.json: a Postgres table with a
// column of each type, as its source wrote it on kind.
type capturedTypes struct {
	SQL        []string `json:"sql"`
	References []struct {
		Subject string          `json:"subject"`
		Schema  json.RawMessage `json:"schema"`
	} `json:"references"`
	Envelope json.RawMessage `json:"envelope"`
	Messages []struct {
		Offset int64  `json:"offset"`
		Key    string `json:"key"`
		Value  string `json:"value"`
	} `json:"messages"`
}

// capturedRow is one row of the captured table, as a change's after image.
type capturedRow struct {
	offset int64
	op     string
	after  map[string]any
}

// loadCaptured decodes the captured messages with the registry's schemas,
// as the sink decodes them, and returns the value record's fields and the
// rows of the changes that have an after image.
func loadCaptured(t *testing.T) (*avro.RecordSchema, []capturedRow) {
	t.Helper()
	raw, err := os.ReadFile("testdata/debezium-types.json")
	if err != nil {
		t.Fatal(err)
	}
	var captured capturedTypes
	if err := json.Unmarshal(raw, &captured); err != nil {
		t.Fatal(err)
	}
	cache := &avro.SchemaCache{}
	var value *avro.RecordSchema
	for _, reference := range captured.References {
		schema, err := avro.ParseBytesWithCache(reference.Schema, "", cache)
		if err != nil {
			t.Fatalf("schema %s: %v", reference.Subject, err)
		}
		if record, ok := schema.(*avro.RecordSchema); ok && record.Name() == "Value" {
			value = record
		}
	}
	envelope, err := avro.ParseBytesWithCache(captured.Envelope, "", cache)
	if err != nil {
		t.Fatal(err)
	}
	if value == nil {
		t.Fatal("no value record among the references")
	}
	var after avro.Schema
	for _, field := range envelope.(*avro.RecordSchema).Fields() {
		if field.Name() == "after" {
			after = field.Type()
		}
	}
	var rows []capturedRow
	for _, message := range captured.Messages {
		if message.Value == "" {
			continue // a tombstone
		}
		data, err := base64.StdEncoding.DecodeString(message.Value)
		if err != nil {
			t.Fatal(err)
		}
		var decoded map[string]any
		if err := avro.Unmarshal(envelope, data[5:], &decoded); err != nil {
			t.Fatalf("message at offset %d: %v", message.Offset, err)
		}
		op, _ := decoded["op"].(string)
		image, ok := unwrap(after, decoded["after"]).(map[string]any)
		if !ok {
			continue // a delete
		}
		rows = append(rows, capturedRow{offset: message.Offset, op: op, after: image})
	}
	return value, rows
}

// null is the text of a null, and refused that of a value Snowflake does
// not hold, which stops the table with the reason.
const null = "<null>"

func refused(reason string) string { return "refused: " + reason }

// md5s is the captured table's large text: the MD5 of each number from 1 to
// 2,000, which Postgres keeps out of line.
var md5s = func() string {
	var b strings.Builder
	for i := 1; i <= 2000; i++ {
		fmt.Fprintf(&b, "%x", md5.Sum([]byte(strconv.Itoa(i))))
	}
	return b.String()
}()

// landed is how each captured column lands: its Snowflake type and its text
// in each captured change with an after image, in the order of the topic:
// the snapshot's rows 1, 2, 4, 5 and 6, the update of row 1, which left its
// large value alone, and the insert of row 3, of nulls but its key. The
// texts are those the Postgres values of testdata/debezium-types.json's SQL
// should have.
var landed = []struct {
	column, typ string
	texts       []string
}{
	{"id", "NUMBER(38,0)", []string{"1", "2", "4", "5", "6", "1", "3"}},
	{"i2", "NUMBER(38,0)", []string{"-32768", "1", null, null, null, "-32768", null}},
	{"i4", "NUMBER(38,0)", []string{"2147483647", "2", null, null, null, "2147483646", null}},
	{"num", "NUMBER(12,3)", []string{"123456789.125", "0.001", null, null, null, "123456789.125", null}},
	{"num_free", "TEXT", []string{"3.14159265358979323846264338327950288", "0", null, null, null, "3.14159265358979323846264338327950288", null}},
	{"r", "FLOAT", []string{"1.5", "0", "NaN", "inf", null, "1.5", null}},
	{"dbl", "FLOAT", []string{"2.718281828459045", "0", "-inf", "inf", null, "2.718281828459045", null}},
	{"cash", "NUMBER(38,2)", []string{"1234.56", "0.00", null, null, null, "1234.56", null}},
	{"flag", "BOOLEAN", []string{"true", "false", null, null, null, "true", null}},
	{"txt", "TEXT", []string{`héllo, "quoted"`, "", null, null, null, `héllo, "quoted"`, null}},
	{"vc", "TEXT", []string{"varchar", "", null, null, null, "varchar", null}},
	{"ch", "TEXT", []string{"ab   ", "     ", null, null, null, "ab   ", null}},
	{"big", "TEXT", []string{md5s, "small", null, null, null, "__debezium_unavailable_value", null}},
	{"bin", "BINARY", []string{"DEADBEEF", "", null, null, null, "DEADBEEF", null}},
	{"d", "DATE", []string{"2026-11-27", "1970-01-01", "9999-12-31", "0001-01-01", "0001-01-01", "2026-11-27", null}},
	{"t", "TIME(6)", []string{"13:45:30.123456", "00:00:00.000000", "23:59:59.999999", null, null, "13:45:30.123456", null}},
	{"ttz", "TIME(6)", []string{"08:15:30.000000", "00:00:00.000000", "23:59:59.999999", null, null, "08:15:30.000000", null}},
	{"ts", "TIMESTAMP_NTZ(6)", []string{"2026-11-27 13:45:30.123456", "1970-01-01 00:00:00.000000", "9999-12-31 23:59:59.999999", "0001-01-01 00:00:00.000000", "0001-01-01 00:00:00.000000", "2026-11-27 13:45:30.123456", null}},
	{"tstz", "TIMESTAMP_TZ(6)", []string{"2026-11-27 12:45:30.123456 +00:00", "1970-01-01 00:00:00.000000 +00:00", "0001-01-01 00:00:00.000000 +00:00", "9999-12-31 23:59:59.999999 +00:00", "9999-12-31 23:59:59.999999 +00:00", "2026-11-27 12:45:30.123456 +00:00", null}},
	{"ts3", "TIMESTAMP_NTZ(6)", []string{"2026-11-27 13:45:30.123000", "1970-01-01 00:00:00.000000", "0001-01-01 00:00:00.000000", refused("the year -4712 is outside Snowflake's, 1 to 9999"), "9999-12-31 23:59:59.999999", "2026-11-27 13:45:30.123000", null}},
	{"iv", "NUMBER(38,0)", []string{"37091106789000", "0", "-86401000000", null, null, "37091106789000", null}},
	{"u", "TEXT", []string{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "00000000-0000-0000-0000-000000000000", null, null, null, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", null}},
	{"j", "VARIANT", []string{`{"a": [1, 2]}`, "null", `"x"`, null, null, `{"a": [1, 2]}`, null}},
	{"jb", "VARIANT", []string{`{"b": {"c": null}}`, "[]", `{"emoji": "😀"}`, null, null, `{"b": {"c": null}}`, null}},
	{"ints", "ARRAY", []string{"[1,2,3]", "[]", "[null,7]", null, null, "[1,2,3]", null}},
	{"txts", "ARRAY", []string{`["x","y z"]`, "[]", `[null,"a,b"]`, null, null, `["x","y z"]`, null}},
	{"mood", "TEXT", []string{"happy", "sad", null, null, null, "happy", null}},
	{"ip", "TEXT", []string{"192.168.0.1", "::1", null, null, null, "192.168.0.1", null}},
	{"net", "TEXT", []string{"10.0.0.0/8", "::/0", null, null, null, "10.0.0.0/8", null}},
	{"mac", "TEXT", []string{"08:00:2b:01:02:03", "00:00:00:00:00:00", null, null, null, "08:00:2b:01:02:03", null}},
	{"x", "TEXT", []string{"<a>b</a>", "<a/>", null, null, null, "<a>b</a>", null}},
	{"bits", "TEXT", []string{"1010", "0000", null, null, null, "1010", null}},
	{"vbits", "TEXT", []string{"110", "", null, null, null, "110", null}},
	{"pt", "GEOMETRY", []string{"0;0101000000000000000000F83F0000000000000440", "0;010100000000000000000000000000000000000000", null, null, null, "0;0101000000000000000000F83F0000000000000440", null}},
	{"rng", "TEXT", []string{"[1,10)", "empty", null, null, null, "[1,10)", null}},
	{"tsv", "TEXT", []string{"'brown' 'fox' 'quick'", "", null, null, null, "'brown' 'fox' 'quick'", null}},
	{"t3", "TIME(6)", []string{"13:45:30.123000", "23:59:59.999000", "00:00:00.000000", null, null, "13:45:30.123000", null}},
	{"wide", "TEXT", []string{"123456789012345678901234567890123456789012345.67891", "-0.00001", null, null, null, "123456789012345678901234567890123456789012345.67891", null}},
	{"nums", "ARRAY", []string{"[1.50,-2.25]", "[]", null, null, null, "[1.50,-2.25]", null}},
	{"dates", "ARRAY", []string{`["2026-11-27","1970-01-01"]`, "[]", null, null, null, `["2026-11-27","1970-01-01"]`, null}},
}

func TestEachTypeMapsExactly(t *testing.T) {
	value, rows := loadCaptured(t)
	if len(rows) != 7 {
		t.Fatalf("%d changes with an after image, want 7", len(rows))
	}
	fields := value.Fields()
	if len(fields) != len(landed) {
		t.Fatalf("%d columns, want %d", len(fields), len(landed))
	}
	for i, field := range fields {
		want := landed[i]
		column, err := ColumnFor(field.Name(), field.Type())
		if err != nil || field.Name() != want.column || column.Type != want.typ {
			t.Errorf("column %s lands as %s (%v), want %s %s", field.Name(), column.Type, err, want.column, want.typ)
			continue
		}
		for j, row := range rows {
			if got := textOf(column, row.after[field.Name()]); got != want.texts[j] {
				t.Errorf("column %s at offset %d: %q, want %q", field.Name(), row.offset, got, want.texts[j])
			}
		}
	}
}

// textOf is a value's text as landed writes it.
func textOf(column Column, value any) string {
	text, err := column.Text(value)
	switch {
	case err != nil:
		_, reason, _ := strings.Cut(err.Error(), ": ")
		return refused(reason)
	case text == nil:
		return null
	}
	return *text
}

// readBack is the SQL that reads a column of a Snowflake type back as text,
// to compare with what was loaded: in the same formats for times and
// binary values, as JSON for semi-structured ones, and as well-known text
// for geometries.
func readBack(column Column) string {
	name := Identifier(column.Name)
	switch {
	case column.Type == "DATE":
		return "TO_VARCHAR(" + name + ", 'YYYY-MM-DD')"
	case strings.HasPrefix(column.Type, "TIME("):
		return "TO_VARCHAR(" + name + ", '" + timeFormat(digitsOf(column.Type)) + "')"
	case strings.HasPrefix(column.Type, "TIMESTAMP_NTZ"):
		return "TO_VARCHAR(" + name + ", '" + timestampFormat(digitsOf(column.Type)) + "')"
	case strings.HasPrefix(column.Type, "TIMESTAMP_TZ"):
		return "TO_VARCHAR(" + name + ", '" + timestampFormat(digitsOf(column.Type)) + " TZH:TZM')"
	case column.Type == "BINARY":
		return "HEX_ENCODE(" + name + ")"
	case column.Type == "VARIANT" || column.Type == "ARRAY":
		return "TO_JSON(" + name + ")"
	case column.Type == "GEOMETRY":
		return "ST_ASWKT(" + name + ")"
	case column.Type == "FLOAT":
		// TO_VARCHAR writes ten digits; the driver, every digit.
		return name
	}
	return "TO_VARCHAR(" + name + ")"
}

func digitsOf(typ string) int {
	digits, _ := strconv.Atoi(typ[strings.Index(typ, "(")+1 : len(typ)-1])
	return digits
}

// stored is what Snowflake reads back where it differs from the text loaded:
// infinities as the driver writes them, JSON without the spaces the
// source's had, numbers as Snowflake writes them, and geometries as
// well-known text.
var stored = map[string]map[string]string{
	"r":    {"inf": "+Inf"},
	"dbl":  {"inf": "+Inf", "-inf": "-Inf"},
	"j":    {`{"a": [1, 2]}`: `{"a":[1,2]}`},
	"jb":   {`{"b": {"c": null}}`: `{"b":{"c":null}}`, `{"emoji": "😀"}`: `{"emoji":"😀"}`},
	"nums": {"[1.50,-2.25]": "[1.5,-2.25]"},
	"pt":   {"0;0101000000000000000000F83F0000000000000440": "POINT(1.5 2.5)", "0;010100000000000000000000000000000000000000": "POINT(0 0)"},
}

func TestEachTypeLandsExactly(t *testing.T) {
	db, _ := testAccount(t)
	ctx := t.Context()
	value, rows := loadCaptured(t)
	var columns []Column
	for _, field := range value.Fields() {
		column, err := ColumnFor(field.Name(), field.Type())
		if err != nil {
			t.Fatal(err)
		}
		columns = append(columns, column)
	}
	// N numbers the changes, as row 1 is there twice.
	definitions, texts, loads, reads, binds := []string{"N NUMBER"}, []string{"N NUMBER"}, []string{"N"}, []string{"N"}, []string{"?"}
	for _, column := range columns {
		definitions = append(definitions, Identifier(column.Name)+" "+column.Type)
		texts = append(texts, Identifier(column.Name)+" TEXT")
		loads = append(loads, fmt.Sprintf(column.Load, Identifier(column.Name)))
		reads = append(reads, readBack(column))
		binds = append(binds, "?")
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	for _, statement := range []string{
		"CREATE TABLE TYPES (" + strings.Join(definitions, ", ") + ")",
		"CREATE TEMPORARY TABLE TYPES_TEXT (" + strings.Join(texts, ", ") + ")",
	} {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	// The texts of each change, as the sink stages them; a value Snowflake
	// does not hold, which stops the table, is left out.
	for j, row := range rows {
		args := make([]any, len(columns)+1)
		args[0] = j
		for i, column := range columns {
			if text, err := column.Text(row.after[value.Fields()[i].Name()]); err == nil && text != nil {
				args[i+1] = *text
			}
		}
		if _, err := conn.ExecContext(ctx, "INSERT INTO TYPES_TEXT VALUES ("+strings.Join(binds, ", ")+")", args...); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := conn.ExecContext(ctx, "INSERT INTO TYPES SELECT "+strings.Join(loads, ", ")+" FROM TYPES_TEXT"); err != nil {
		t.Fatalf("load: %v", err)
	}

	result, err := conn.QueryContext(ctx, "SELECT "+strings.Join(reads, ", ")+" FROM TYPES ORDER BY N")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = result.Close() }()
	var landedRows [][]sql.NullString
	for result.Next() {
		values := make([]sql.NullString, len(columns)+1)
		pointers := make([]any, len(values))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := result.Scan(pointers...); err != nil {
			t.Fatal(err)
		}
		landedRows = append(landedRows, values[1:])
	}
	if err := result.Err(); err != nil {
		t.Fatal(err)
	}
	if len(landedRows) != len(rows) {
		t.Fatalf("%d rows landed, want %d", len(landedRows), len(rows))
	}
	for j, values := range landedRows {
		for i, column := range columns {
			want := landed[i].texts[j]
			if strings.HasPrefix(want, "refused: ") {
				want = null
			} else if s, ok := stored[landed[i].column][want]; ok {
				want = s
			} else if strings.HasPrefix(column.Type, "TIMESTAMP_TZ") {
				// Snowflake writes UTC's offset as Z.
				want = strings.Replace(want, " +00:00", " Z", 1)
			}
			got := null
			if values[i].Valid {
				got = values[i].String
			}
			if got != want {
				t.Errorf("column %s of row %s (%s): Snowflake holds %q, want %q", column.Name, landed[0].texts[j], column.Type, short(got), short(want))
			}
		}
	}
}

func short(s string) string {
	if len(s) > 80 {
		return s[:80] + "..."
	}
	return s
}

// TestTypesTheCaptureLacks maps the types testdata/debezium-types.json does
// not have, from schemas as Debezium writes them.
func TestTypesTheCaptureLacks(t *testing.T) {
	for _, c := range []struct {
		what, schema string
		value        any
		typ, text    string
	}{
		{
			"numeric(5,-2), which Avro has no decimal for",
			`{"type": "bytes", "connect.name": "org.apache.kafka.connect.data.Decimal", "logicalType": "decimal", "precision": 5, "scale": -2, "connect.parameters": {"scale": "-2", "connect.decimal.precision": "5"}}`,
			[]byte{0x04, 0xd2},
			"TEXT", "123400",
		},
		{
			"numeric(2,5), whose scale is above its precision",
			`{"type": "bytes", "connect.name": "org.apache.kafka.connect.data.Decimal", "logicalType": "decimal", "precision": 2, "scale": 5, "connect.parameters": {"scale": "5", "connect.decimal.precision": "2"}}`,
			[]byte{0xff, 0x85},
			"TEXT", "-0.00123",
		},
		{
			"bit(16), its bytes least significant first",
			`{"type": "bytes", "connect.name": "io.debezium.data.Bits", "connect.parameters": {"length": "16"}}`,
			[]byte{0x01, 0x80},
			"TEXT", "1000000000000001",
		},
		{
			"a PostGIS geometry with an SRID",
			`{"type": "record", "name": "Geometry", "namespace": "io.debezium.data.geometry", "fields": [{"name": "wkb", "type": "bytes"}, {"name": "srid", "type": ["null", "int"]}]}`,
			map[string]any{"wkb": []byte{0x01, 0x01}, "srid": map[string]any{"int": 4326}},
			"GEOMETRY", "4326;0101",
		},
		{
			"a PostGIS geography",
			`{"type": "record", "name": "Geography", "namespace": "io.debezium.data.geometry", "fields": [{"name": "wkb", "type": "bytes"}, {"name": "srid", "type": ["null", "int"]}]}`,
			map[string]any{"wkb": []byte{0x01, 0x01}, "srid": map[string]any{"int": 4326}},
			"GEOGRAPHY", "0101",
		},
		{
			"hstore, which Debezium writes as JSON",
			`{"type": "string", "connect.name": "io.debezium.data.Json"}`,
			`{"a": "1"}`, "VARIANT", `{"a": "1"}`,
		},
		{
			"real[] with NaN, which JSON has no number for",
			`{"type": "array", "items": ["null", "float"]}`,
			[]any{float32(1.5), map[string]any{"float": float32(math.NaN())}, nil},
			"ARRAY", `[1.5,"NaN",null]`,
		},
	} {
		schema, err := avro.Parse(c.schema)
		if err != nil {
			t.Fatalf("%s: %v", c.what, err)
		}
		column, err := ColumnFor("c", schema)
		if err != nil {
			t.Errorf("%s: %v", c.what, err)
			continue
		}
		if got := textOf(column, c.value); column.Type != c.typ || got != c.text {
			t.Errorf("%s lands as %s %q, want %s %q", c.what, column.Type, got, c.typ, c.text)
		}
	}

	// Bytes of a semantic type the mapping does not know are refused rather
	// than landed as something else.
	for _, refused := range []string{
		`{"type": "bytes", "connect.name": "io.debezium.data.Unknown"}`,
		`{"type": "record", "name": "SparseDoubleVector", "namespace": "io.debezium.data", "connect.name": "io.debezium.data.SparseDoubleVector", "fields": [{"name": "dimensions", "type": "int"}]}`,
		`{"type": "array", "items": {"type": "record", "name": "SparseDoubleVector", "namespace": "io.debezium.data", "fields": [{"name": "dimensions", "type": "int"}]}}`,
		`{"type": "array", "items": {"type": "array", "items": "int"}}`,
	} {
		if _, err := ColumnFor("c", avro.MustParse(refused)); err == nil || !strings.Contains(err.Error(), "no Snowflake type holds") {
			t.Errorf("%s: %v, want it refused", refused, err)
		}
	}
}

// fieldValue is a value as the sink decodes it: written as the field of a
// row, then read back into an any, so that a union's branch comes wrapped
// as hamba/avro wraps it.
func fieldValue(t *testing.T, schema string, value any) any {
	t.Helper()
	row := avro.MustParse(`{"type": "record", "name": "Row", "fields": [{"name": "c", "type": ` + schema + `}]}`)
	data, err := avro.Marshal(row, map[string]any{"c": value})
	if err != nil {
		t.Fatalf("writing %v as %s: %v", value, schema, err)
	}
	var decoded map[string]any
	if err := avro.Unmarshal(row, data, &decoded); err != nil {
		t.Fatalf("reading %s: %v", schema, err)
	}
	return decoded["c"]
}

// Plain Avro's logical types and complex types, as producers of their own
// write them, without Debezium's connect.name.
var plainAvro = []struct {
	what, schema string
	value        any
	typ, text    string
}{
	{"a date", `{"type": "int", "logicalType": "date"}`, instant("2026-12-12T00:00:00Z"), "DATE", "2026-12-12"},
	{"a time in milliseconds", `{"type": "int", "logicalType": "time-millis"}`, 13*time.Hour + 45*time.Minute + 1500*time.Millisecond, "TIME(6)", "13:45:01.500000"},
	{"a time in microseconds", `{"type": "long", "logicalType": "time-micros"}`, 13*time.Hour + 45*time.Minute + 1123456*time.Microsecond, "TIME(6)", "13:45:01.123456"},
	{"a timestamp in microseconds", `{"type": "long", "logicalType": "timestamp-micros"}`, instant("2026-12-12T13:45:01.123456Z"), "TIMESTAMP_TZ(6)", "2026-12-12 13:45:01.123456 +00:00"},
	{"a timestamp before 1970", `{"type": "long", "logicalType": "timestamp-millis"}`, instant("1969-07-20T20:17:40Z"), "TIMESTAMP_TZ(6)", "1969-07-20 20:17:40.000000 +00:00"},
	{"the last millisecond Snowflake holds", `{"type": "long", "logicalType": "timestamp-millis"}`, instant("9999-12-31T23:59:59.999Z"), "TIMESTAMP_TZ(6)", "9999-12-31 23:59:59.999000 +00:00"},
	{"a year Snowflake does not hold", `{"type": "long", "logicalType": "timestamp-micros"}`, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), "TIMESTAMP_TZ(6)", refused("the year 10000 is outside Snowflake's, 1 to 9999")},
	{"a local timestamp in microseconds", `{"type": "long", "logicalType": "local-timestamp-micros"}`, wallClock("2026-12-12T13:45:01.123456"), "TIMESTAMP_NTZ(6)", "2026-12-12 13:45:01.123456"},
	{"a local timestamp in milliseconds", `{"type": "long", "logicalType": "local-timestamp-millis"}`, wallClock("2026-12-12T13:45:01.5"), "TIMESTAMP_NTZ(6)", "2026-12-12 13:45:01.500000"},
	{"a decimal", `{"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}`, decimal("1234.5"), "NUMBER(10,2)", "1234.50"},
	{"a decimal of fixed size", `{"type": "fixed", "name": "Price", "size": 8, "logicalType": "decimal", "precision": 18, "scale": 4}`, decimal("12.3456"), "NUMBER(18,4)", "12.3456"},
	{"a decimal wider than a NUMBER", `{"type": "bytes", "logicalType": "decimal", "precision": 40, "scale": 0}`, decimal("123"), "TEXT", "123"},
	{"a uuid", `{"type": "string", "logicalType": "uuid"}`, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "TEXT", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
	{"an enum", `{"type": "enum", "name": "Status", "symbols": ["NEW", "PAID"]}`, "PAID", "TEXT", "PAID"},
	{"a fixed", `{"type": "fixed", "name": "Hash", "size": 4}`, [4]byte{0xde, 0xad, 0xbe, 0xef}, "BINARY", "DEADBEEF"},
	{"a map", `{"type": "map", "values": "long"}`, map[string]any{"b": int64(2), "a": int64(1)}, "VARIANT", `{"a":1,"b":2}`},
	{
		"a record, with a date and an array",
		`{"type": "record", "name": "Address", "fields": [{"name": "city", "type": "string"}, {"name": "since", "type": {"type": "int", "logicalType": "date"}}, {"name": "lines", "type": {"type": "array", "items": "string"}}]}`,
		map[string]any{"city": "Oslo", "since": instant("2020-01-31T00:00:00Z"), "lines": []any{"a", "b"}},
		"VARIANT", `{"city":"Oslo","lines":["a","b"],"since":"2020-01-31"}`,
	},
	{
		"a record that names its types once and uses them again",
		`{"type": "record", "name": "Order", "fields": [{"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["NEW", "PAID"]}}, {"name": "billing", "type": {"type": "record", "name": "Address", "fields": [{"name": "city", "type": "string"}]}}, {"name": "shipping", "type": "Address"}, {"name": "history", "type": {"type": "map", "values": "Status"}}]}`,
		map[string]any{"status": "NEW", "billing": map[string]any{"city": "Oslo"}, "shipping": map[string]any{"city": "Bergen"}, "history": map[string]any{"may": "PAID"}},
		"VARIANT", `{"billing":{"city":"Oslo"},"history":{"may":"PAID"},"shipping":{"city":"Bergen"},"status":"NEW"}`,
	},
	{
		"a record that holds itself",
		`{"type": "record", "name": "Node", "fields": [{"name": "v", "type": "int"}, {"name": "next", "type": ["null", "Node"]}]}`,
		map[string]any{"v": 1, "next": map[string]any{"Node": map[string]any{"v": 2, "next": nil}}},
		"VARIANT", `{"next":{"next":null,"v":2},"v":1}`,
	},
	{"a map whose one key is named map", `{"type": "map", "values": "long"}`, map[string]any{"map": int64(5)}, "VARIANT", `{"map":5}`},
	{"a record with a NaN, which JSON has no number for", `{"type": "record", "name": "Reading", "fields": [{"name": "v", "type": "double"}]}`, map[string]any{"v": math.NaN()}, "VARIANT", `{"v":"NaN"}`},
	// Kafka Connect's types, as a producer the customer runs on Kafka
	// Connect writes them, land by their Avro types too.
	{"a Kafka Connect timestamp", `{"type": "long", "connect.name": "org.apache.kafka.connect.data.Timestamp", "logicalType": "timestamp-millis"}`, instant("2026-12-12T13:45:01.5Z"), "TIMESTAMP_TZ(6)", "2026-12-12 13:45:01.500000 +00:00"},
	{"bytes a producer names", `{"type": "bytes", "connect.name": "com.acme.Hash"}`, []byte{0xca, 0xfe}, "BINARY", "CAFE"},
	{"a record with a field of type null", `{"type": "record", "name": "Gap", "fields": [{"name": "n", "type": "null"}, {"name": "v", "type": "int"}]}`, map[string]any{"n": nil, "v": 1}, "VARIANT", `{"n":null,"v":1}`},
	{"a Kafka Connect record", `{"type": "record", "name": "Line", "namespace": "shop", "connect.name": "shop.Line", "fields": [{"name": "sku", "type": "string"}]}`, map[string]any{"sku": "A1"}, "VARIANT", `{"sku":"A1"}`},
	// Optional fields, the usual kind: hamba/avro decodes most branches
	// bare, and wraps the rest under their names.
	{"an optional timestamp", `["null", {"type": "long", "logicalType": "timestamp-micros"}]`, instant("2026-12-12T13:45:01.123456Z"), "TIMESTAMP_TZ(6)", "2026-12-12 13:45:01.123456 +00:00"},
	{"an optional timestamp, null", `["null", {"type": "long", "logicalType": "timestamp-micros"}]`, nil, "TIMESTAMP_TZ(6)", null},
	{"an optional date", `["null", {"type": "int", "logicalType": "date"}]`, instant("2026-12-12T00:00:00Z"), "DATE", "2026-12-12"},
	{"an optional decimal", `["null", {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}]`, decimal("7.5"), "NUMBER(10,2)", "7.50"},
	{"an optional enum", `["null", {"type": "enum", "name": "Status", "symbols": ["NEW", "PAID"]}]`, map[string]any{"Status": "NEW"}, "TEXT", "NEW"},
	{"an optional local timestamp", `["null", {"type": "long", "logicalType": "local-timestamp-micros"}]`, map[string]any{"long.local-timestamp-micros": wallClock("2026-12-12T13:45:01.123456")}, "TIMESTAMP_NTZ(6)", "2026-12-12 13:45:01.123456"},
	{"an optional map", `["null", {"type": "map", "values": "long"}]`, map[string]any{"map": map[string]any{"a": int64(1)}}, "VARIANT", `{"a":1}`},
}

// wallClock is a local timestamp as hamba/avro writes and reads it: that
// wall clock in the process's zone.
func wallClock(s string) time.Time {
	t := instant(s + "Z")
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.Local)
}

func instant(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t
}

func decimal(s string) *big.Rat {
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		panic(s)
	}
	return r
}

func TestPlainAvroTypesMapExactly(t *testing.T) {
	for _, c := range plainAvro {
		column, err := ColumnFor("c", avro.MustParse(c.schema))
		if err != nil {
			t.Errorf("%s: %v", c.what, err)
			continue
		}
		if got := textOf(column, fieldValue(t, c.schema, c.value)); column.Type != c.typ || got != c.text {
			t.Errorf("%s lands as %s %q, want %s %q", c.what, column.Type, got, c.typ, c.text)
		}
	}

	// A union of several types has no one column to land in; its refusal
	// names them.
	_, err := ColumnFor("c", avro.MustParse(`["null", "int", "string"]`))
	if err == nil || !strings.Contains(err.Error(), "int") || !strings.Contains(err.Error(), "string") {
		t.Errorf("a union of int and string: %v, want it refused, naming both", err)
	}
	// A record's value without one of its fields is not of its schema;
	// landing the field as null would lose it.
	record, err := ColumnFor("c", avro.MustParse(`{"type": "record", "name": "Address", "fields": [{"name": "city", "type": "string"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := textOf(record, map[string]any{"town": "Oslo"}); got != refused("field city: a record without it") {
		t.Errorf("a record without its field lands as %q, want it refused", got)
	}
	_, err = ColumnFor("c", avro.MustParse(`{"type": "fixed", "name": "Wait", "size": 12, "logicalType": "duration"}`))
	if err == nil || !strings.Contains(err.Error(), "duration") {
		t.Errorf("a duration: %v, want it refused, naming it", err)
	}
}

// hamba/avro decodes a local timestamp as the process's zone's time, with
// the wall clock of the count; it lands as that wall clock.
func TestLocalTimestampsKeepTheirWallClock(t *testing.T) {
	local := time.Local
	time.Local = time.FixedZone("UTC+5:30", 5*3600+1800)
	t.Cleanup(func() { time.Local = local })
	wall := instant("2026-12-12T13:45:01.123456Z")
	for logical, count := range map[string]int64{"local-timestamp-micros": wall.UnixMicro(), "local-timestamp-millis": wall.UnixMilli()} {
		data, err := avro.Marshal(avro.MustParse(`{"type": "record", "name": "Row", "fields": [{"name": "c", "type": "long"}]}`), map[string]any{"c": count})
		if err != nil {
			t.Fatal(err)
		}
		schema := `{"type": "long", "logicalType": "` + logical + `"}`
		var decoded map[string]any
		if err := avro.Unmarshal(avro.MustParse(`{"type": "record", "name": "Row", "fields": [{"name": "c", "type": `+schema+`}]}`), data, &decoded); err != nil {
			t.Fatal(err)
		}
		column, err := ColumnFor("c", avro.MustParse(schema))
		if err != nil {
			t.Fatal(err)
		}
		want := wall.Truncate(time.Millisecond).Format("2006-01-02 15:04:05.000000")
		if logical == "local-timestamp-micros" {
			want = "2026-12-12 13:45:01.123456"
		}
		if got := textOf(column, decoded["c"]); got != want {
			t.Errorf("%s lands as %q, want %q", logical, got, want)
		}
	}
}

func TestPlainAvroTypesLandExactly(t *testing.T) {
	db, _ := testAccount(t)
	ctx := t.Context()
	// One row, a column per type: C0, C1 and so on.
	var columns []Column
	definitions, texts, loads, reads, args := []string{}, []string{}, []string{}, []string{}, []any{}
	for i, c := range plainAvro {
		column, err := ColumnFor(fmt.Sprintf("c%d", i), avro.MustParse(c.schema))
		if err != nil {
			t.Fatalf("%s: %v", c.what, err)
		}
		columns = append(columns, column)
		definitions = append(definitions, Identifier(column.Name)+" "+column.Type)
		texts = append(texts, Identifier(column.Name)+" TEXT")
		loads = append(loads, fmt.Sprintf(column.Load, Identifier(column.Name)))
		reads = append(reads, readBack(column))
		// A value Snowflake does not hold, which stops the table, is left out.
		var arg any
		if text, err := column.Text(fieldValue(t, c.schema, c.value)); err == nil && text != nil {
			arg = *text
		}
		args = append(args, arg)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	binds := strings.TrimSuffix(strings.Repeat("?, ", len(columns)), ", ")
	for _, statement := range []string{
		"CREATE TABLE PLAIN_TYPES (" + strings.Join(definitions, ", ") + ")",
		"CREATE TEMPORARY TABLE PLAIN_TYPES_TEXT (" + strings.Join(texts, ", ") + ")",
	} {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	if _, err := conn.ExecContext(ctx, "INSERT INTO PLAIN_TYPES_TEXT VALUES ("+binds+")", args...); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT INTO PLAIN_TYPES SELECT "+strings.Join(loads, ", ")+" FROM PLAIN_TYPES_TEXT"); err != nil {
		t.Fatalf("load: %v", err)
	}
	values := make([]sql.NullString, len(columns))
	pointers := make([]any, len(values))
	for i := range values {
		pointers[i] = &values[i]
	}
	if err := conn.QueryRowContext(ctx, "SELECT "+strings.Join(reads, ", ")+" FROM PLAIN_TYPES").Scan(pointers...); err != nil {
		t.Fatal(err)
	}
	for i, c := range plainAvro {
		want := c.text
		switch {
		case strings.HasPrefix(want, "refused: "):
			want = null
		case strings.HasPrefix(c.typ, "TIMESTAMP_TZ"):
			// Snowflake writes UTC's offset as Z.
			want = strings.Replace(want, " +00:00", " Z", 1)
		}
		got := null
		if values[i].Valid {
			got = values[i].String
		}
		if got != want {
			t.Errorf("%s (%s): Snowflake holds %q, want %q", c.what, c.typ, got, want)
		}
	}
}

// TestInfiniteDatesLandAsTheNearest covers both pairs of numbers Debezium
// writes for them: for copied rows and for streamed changes.
func TestInfiniteDatesLandAsTheNearest(t *testing.T) {
	schema, err := avro.Parse(`{"type": "int", "connect.name": "io.debezium.time.Date"}`)
	if err != nil {
		t.Fatal(err)
	}
	column, err := ColumnFor("day", schema)
	if err != nil {
		t.Fatal(err)
	}
	for days, want := range map[int]string{
		-622191234: "9999-12-31", 2146033979: "9999-12-31",
		-625821272: "0001-01-01", -2147472691: "0001-01-01",
		20818: "2026-12-31",
	} {
		text, err := column.Text(days)
		if err != nil || *text != want {
			t.Errorf("the date %d lands as %v, %v, want %s", days, text, err, want)
		}
	}
}
