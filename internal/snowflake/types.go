package snowflake

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/hamba/avro/v2"
)

// The type mapping (docs/snowflake.md, Types): how each column of a source's
// table, as Debezium writes it with the source's settings, lands in
// Snowflake. A batch reaches Snowflake as text, which a column's Load turns
// into its Snowflake type: one exact text form per type, with formats given
// in full, so that no session setting of the customer's account changes how
// a value is read.

// Debezium's semantic types, which its schemas carry as connect.name.
const (
	debeziumDate                 = "io.debezium.time.Date"
	debeziumTime                 = "io.debezium.time.Time"
	debeziumMicroTime            = "io.debezium.time.MicroTime"
	debeziumNanoTime             = "io.debezium.time.NanoTime"
	debeziumTimestamp            = "io.debezium.time.Timestamp"
	debeziumMicroTimestamp       = "io.debezium.time.MicroTimestamp"
	debeziumNanoTimestamp        = "io.debezium.time.NanoTimestamp"
	debeziumZonedTime            = "io.debezium.time.ZonedTime"
	debeziumZonedTimestamp       = "io.debezium.time.ZonedTimestamp"
	debeziumMicroDuration        = "io.debezium.time.MicroDuration"
	debeziumJSON                 = "io.debezium.data.Json"
	debeziumVariableScaleDecimal = "io.debezium.data.VariableScaleDecimal"
	debeziumPoint                = "io.debezium.data.geometry.Point"
	debeziumGeometry             = "io.debezium.data.geometry.Geometry"
	debeziumGeography            = "io.debezium.data.geometry.Geography"
	debeziumBits                 = "io.debezium.data.Bits"
	connectDecimal               = "org.apache.kafka.connect.data.Decimal"
	connectDecimalPrecision      = "connect.decimal.precision"
)

// maxPrecision is the most digits a Snowflake NUMBER holds.
const maxPrecision = 38

// Column is how a source column lands in Snowflake.
type Column struct {
	// Name is the warehouse column's name (WarehouseName).
	Name string
	// Type is its Snowflake type, such as NUMBER(12,3).
	Type string
	// Load is the SQL that turns the column's text, %[1]s, into its Type;
	// fmt.Sprintf(Load, text) writes it.
	Load string
	// text writes a value as Load reads it; it never sees a null.
	text func(any) (string, error)
	// field is the field's Avro schema, as it was declared.
	field avro.Schema
}

// ColumnFor returns how a column of a source's table lands, from its name
// and its field's schema: Debezium's, with its semantic types, or plain
// Avro's, as producers of the customer's own write it.
func ColumnFor(postgres string, schema avro.Schema) (Column, error) {
	column, err := mapping(nonNull(schema))
	if err != nil {
		return Column{}, fmt.Errorf("column %s: %w", postgres, err)
	}
	column.Name = WarehouseName(postgres)
	column.field = schema
	return column, nil
}

// Text returns a decoded value of the column as its Load reads it, or nil
// for a null. Value is as hamba/avro decodes it into an any, with a union's
// branch wrapped in a map of the branch's name or not.
func (c Column) Text(value any) (*string, error) {
	value = unwrap(c.field, value)
	if value == nil {
		return nil, nil
	}
	text, err := c.text(value)
	if err == nil {
		err = c.withinLimit(text)
	}
	if err != nil {
		return nil, fmt.Errorf("column %s: %w", c.Name, err)
	}
	return &text, nil
}

// Snowflake's limits on a value, in bytes.
const (
	maxTextBytes   = 16 << 20
	maxBinaryBytes = 8 << 20
)

// withinLimit says whether Snowflake holds a value of the column's text.
func (c Column) withinLimit(text string) error {
	switch {
	case c.Type == "BINARY" && len(text)/2 > maxBinaryBytes:
		return fmt.Errorf("a value of %d bytes is larger than Snowflake's %d MB for a binary value", len(text)/2, maxBinaryBytes>>20)
	case len(text) > maxTextBytes:
		return fmt.Errorf("a value of %d bytes is larger than Snowflake's %d MB for a value", len(text), maxTextBytes>>20)
	}
	return nil
}

// nonNull is a field's schema without the null branch Debezium gives every
// optional column.
func nonNull(schema avro.Schema) avro.Schema {
	if ref, ok := schema.(*avro.RefSchema); ok {
		return nonNull(ref.Schema())
	}
	union, ok := schema.(*avro.UnionSchema)
	if !ok {
		return schema
	}
	var others []avro.Schema
	for _, branch := range union.Types() {
		if branch.Type() != avro.Null {
			others = append(others, branch)
		}
	}
	if len(others) == 1 {
		return nonNull(others[0])
	}
	return schema
}

// unwrap returns a value of a field without the map hamba/avro wraps some
// of a union's branches in, such as {"long.local-timestamp-micros": t}. A
// field that is no union is never wrapped, whatever its value's keys.
func unwrap(field avro.Schema, value any) any {
	if _, ok := field.(*avro.UnionSchema); !ok {
		return value
	}
	wrapped, ok := value.(map[string]any)
	if !ok || len(wrapped) != 1 {
		return value
	}
	if inner, ok := wrapped[branchName(nonNull(field))]; ok {
		return inner
	}
	return value
}

// branchName is the name hamba/avro wraps a union's branch in: a named
// type's full name, else its type and any logical type, as long.date.
func branchName(schema avro.Schema) string {
	if ref, ok := schema.(*avro.RefSchema); ok {
		schema = ref.Schema()
	}
	if named, ok := schema.(avro.NamedSchema); ok {
		return named.FullName()
	}
	name := string(schema.Type())
	if logical, ok := schema.(avro.LogicalTypeSchema); ok && logical.Logical() != nil {
		name += "." + string(logical.Logical().Type())
	}
	return name
}

// debeziumType says whether a semantic type is Debezium's own, which lands
// only as the mapping knows it. Others, Kafka Connect's among them, land by
// their Avro types.
func debeziumType(semantic string) bool { return strings.HasPrefix(semantic, "io.debezium.") }

// semanticType is a schema's connect.name, or a record's name.
func semanticType(schema avro.Schema) string {
	if named, ok := schema.(avro.NamedSchema); ok {
		return named.FullName()
	}
	if withProps, ok := schema.(interface{ Prop(string) any }); ok {
		if name, ok := withProps.Prop("connect.name").(string); ok {
			return name
		}
	}
	return ""
}

func mapping(schema avro.Schema) (Column, error) {
	semantic := semanticType(schema)
	switch s := schema.(type) {
	case *avro.PrimitiveSchema:
		if decimal, ok := s.Logical().(*avro.DecimalLogicalSchema); ok {
			return decimalColumn(s, decimal), nil
		}
		return primitiveColumn(s, semantic)
	case *avro.FixedSchema:
		return fixedColumn(s)
	case *avro.EnumSchema:
		return Column{Type: "TEXT", Load: "%s", text: stringText}, nil
	case *avro.MapSchema:
		return variantColumn(s)
	case *avro.RecordSchema:
		switch semantic {
		case debeziumVariableScaleDecimal:
			// Postgres's numeric without a precision holds more digits than
			// any NUMBER, and a scale of its own in every row: it lands as
			// its exact text.
			return Column{Type: "TEXT", Load: "%s", text: variableScaleDecimal}, nil
		case debeziumPoint, debeziumGeometry:
			// The text is the geometry's SRID, 0 for none, and its
			// well-known binary: <srid>;<hex>.
			return Column{
				Type: "GEOMETRY",
				Load: "TO_GEOMETRY(SPLIT_PART(%[1]s, ';', 2), SPLIT_PART(%[1]s, ';', 1)::INTEGER)",
				text: func(value any) (string, error) { return geometryText(value, true) },
			}, nil
		case debeziumGeography:
			// Snowflake's geographies are all WGS 84.
			return Column{Type: "GEOGRAPHY", Load: "TO_GEOGRAPHY(%s)", text: func(value any) (string, error) { return geometryText(value, false) }}, nil
		}
		if !debeziumType(semantic) {
			return variantColumn(s)
		}
	case *avro.ArraySchema:
		elements := nonNull(s.Items())
		if _, err := jsonValue(elements, nil); err != nil {
			return Column{}, fmt.Errorf("an array of %s: %w", describe(elements), err)
		}
		return Column{Type: "ARRAY", Load: "PARSE_JSON(%s)::ARRAY", text: func(value any) (string, error) {
			items, ok := value.([]any)
			if !ok {
				return "", unexpected(value)
			}
			array := make([]any, len(items))
			for i, item := range items {
				converted, err := jsonValue(elements, unwrap(s.Items(), item))
				if err != nil {
					return "", err
				}
				array[i] = converted
			}
			return marshalJSON(array)
		}}, nil
	}
	return Column{}, fmt.Errorf("no Snowflake type holds %s", describe(schema))
}

func describe(schema avro.Schema) string {
	if union, ok := schema.(*avro.UnionSchema); ok {
		var branches []string
		for _, branch := range union.Types() {
			if branch.Type() != avro.Null {
				branches = append(branches, describe(branch))
			}
		}
		return "a union of " + strings.Join(branches, " and ")
	}
	if semantic := semanticType(schema); semantic != "" {
		return semantic
	}
	return string(schema.Type())
}

func decimalColumn(schema avro.Schema, decimal *avro.DecimalLogicalSchema) Column {
	scale := decimal.Scale()
	// Debezium says a numeric's precision in connect.parameters; money,
	// which has none, holds at most 19 digits. A plain decimal says its own.
	precision := maxPrecision
	if p, err := strconv.Atoi(parameter(schema, connectDecimalPrecision)); err == nil {
		precision = p
	} else if semanticType(schema) != connectDecimal {
		precision = decimal.Precision()
	}
	text := func(value any) (string, error) {
		rat, ok := value.(*big.Rat)
		if !ok {
			return "", unexpected(value)
		}
		return rat.FloatString(scale), nil
	}
	if precision > maxPrecision {
		// More digits than a NUMBER holds: the exact text.
		return Column{Type: "TEXT", Load: "%s", text: text}
	}
	return Column{Type: fmt.Sprintf("NUMBER(%d,%d)", precision, scale), Load: fmt.Sprintf("TO_NUMBER(%%s, %d, %d)", precision, scale), text: text}
}

// Snowflake's years run from 1 to 9999.
const (
	minSnowflakeYear = 1
	maxSnowflakeYear = 9999
)

// timeFormat and timestampFormat are Snowflake's formats of the texts of
// times and timestamps with the digits of a second's fraction, which the
// texts have exactly: more would round on loading, and could round the last
// moment Snowflake holds past it.
func timeFormat(digits int) string      { return "HH24:MI:SS.FF" + strconv.Itoa(digits) }
func timestampFormat(digits int) string { return "YYYY-MM-DD " + timeFormat(digits) }

// goTime is Go's layout of the same texts.
func goTime(digits int) string { return "15:04:05." + strings.Repeat("0", digits) }

// Postgres's infinity and -infinity, which Debezium writes as these values,
// land as the last and first moments Snowflake holds, as the nearest it
// has: pgjdbc's values in milliseconds for timestamp(0) to timestamp(3),
// the largest and smallest int64 in microseconds for wider timestamps, and
// InfiniteDate's for dates. Postgres's 24:00:00 lands as the day's last
// moment, for the same reason.
var (
	infiniteMillis = [2]int64{9223372036825200000, -9223372036832400000}
	infiniteMicros = [2]int64{math.MaxInt64, math.MinInt64}
	lastMoment     = time.Date(maxSnowflakeYear, 12, 31, 23, 59, 59, 999999999, time.UTC)
	firstMoment    = time.Date(minSnowflakeYear, 1, 1, 0, 0, 0, 0, time.UTC)
)

// InfiniteDate returns 1 for the days that stand for a date's infinity, -1
// for those of its -infinity, and 0 for every other. Debezium writes one
// pair for rows it copies, pgjdbc's milliseconds in days overflowing an
// int32, and another for changes it streams.
func InfiniteDate(days int64) int {
	switch days {
	case -622191234, 2146033979:
		return 1
	case -625821272, -2147472691:
		return -1
	}
	return 0
}

// infinite returns the moment an infinity lands as, if n is one.
func infinite(n int64, infinities [2]int64) (time.Time, bool) {
	switch n {
	case infinities[0]:
		return lastMoment, true
	case infinities[1]:
		return firstMoment, true
	}
	return time.Time{}, false
}

func primitiveColumn(schema *avro.PrimitiveSchema, semantic string) (Column, error) {
	switch schema.Type() {
	case avro.Int, avro.Long:
		switch semantic {
		case debeziumDate:
			return Column{Type: "DATE", Load: "TO_DATE(%s, 'YYYY-MM-DD')", text: dateText}, nil
		case debeziumTime:
			// Milliseconds land as microseconds, exactly, so that a time
			// widened in Postgres changes nothing in Snowflake, which
			// cannot widen a time's precision in place.
			return timeColumn(6, time.Millisecond), nil
		case debeziumMicroTime:
			return timeColumn(6, time.Microsecond), nil
		case debeziumNanoTime:
			return timeColumn(9, time.Nanosecond), nil
		case debeziumTimestamp:
			// As with times.
			return timestampColumn(6, time.Millisecond), nil
		case debeziumMicroTimestamp:
			return timestampColumn(6, time.Microsecond), nil
		case debeziumNanoTimestamp:
			return timestampColumn(9, time.Nanosecond), nil
		}
		if logical := schema.Logical(); logical != nil && !debeziumType(semantic) {
			switch logical.Type() {
			case avro.Date:
				return Column{Type: "DATE", Load: "TO_DATE(%s, 'YYYY-MM-DD')", text: dayText}, nil
			case avro.TimeMillis, avro.TimeMicros:
				// Milliseconds land as microseconds, as Debezium's times do.
				return Column{Type: "TIME(6)", Load: "TO_TIME(%s, '" + timeFormat(6) + "')", text: durationText}, nil
			case avro.TimestampMillis, avro.TimestampMicros:
				return Column{Type: "TIMESTAMP_TZ(6)", Load: "TO_TIMESTAMP_TZ(%s, '" + timestampFormat(6) + " TZH:TZM')", text: instantText}, nil
			case avro.LocalTimestampMillis, avro.LocalTimestampMicros:
				return Column{Type: "TIMESTAMP_NTZ(6)", Load: "TO_TIMESTAMP_NTZ(%s, '" + timestampFormat(6) + "')", text: localTimestampText}, nil
			}
		}
		// Integers, and intervals in microseconds (MicroDuration).
		return Column{Type: "NUMBER(38,0)", Load: "TO_NUMBER(%s, 38, 0)", text: integerText}, nil
	case avro.Float, avro.Double:
		return Column{Type: "FLOAT", Load: "TO_DOUBLE(%s)", text: floatText}, nil
	case avro.Boolean:
		return Column{Type: "BOOLEAN", Load: "TO_BOOLEAN(%s)", text: func(value any) (string, error) {
			b, ok := value.(bool)
			if !ok {
				return "", unexpected(value)
			}
			return strconv.FormatBool(b), nil
		}}, nil
	case avro.Bytes:
		switch semantic {
		case debeziumBits:
			return Column{Type: "TEXT", Load: "%s", text: bitsText(parameter(schema, "length"))}, nil
		case connectDecimal:
			// A decimal Avro has no logical type for, as with a negative
			// scale or one above its precision, which Postgres 15 allows.
			scale, err := strconv.ParseInt(parameter(schema, "scale"), 10, 32)
			if err != nil {
				return Column{}, errors.New("a decimal without a scale")
			}
			return Column{Type: "TEXT", Load: "%s", text: func(value any) (string, error) {
				b, ok := value.([]byte)
				if !ok {
					return "", unexpected(value)
				}
				return DecimalText(b, scale), nil
			}}, nil
		}
		if !debeziumType(semantic) {
			return Column{Type: "BINARY", Load: "TO_BINARY(%s, 'HEX')", text: func(value any) (string, error) {
				b, ok := value.([]byte)
				if !ok {
					return "", unexpected(value)
				}
				return hexText(b), nil
			}}, nil
		}
	case avro.String:
		switch semantic {
		case debeziumZonedTimestamp:
			// Postgres keeps microseconds.
			return Column{Type: "TIMESTAMP_TZ(6)", Load: "TO_TIMESTAMP_TZ(%s, '" + timestampFormat(6) + " TZH:TZM')", text: zonedTimestampText}, nil
		case debeziumZonedTime:
			// Snowflake's times have no zone; Debezium's are in UTC.
			return Column{Type: "TIME(6)", Load: "TO_TIME(%s, '" + timeFormat(6) + "')", text: zonedTimeText}, nil
		case debeziumJSON:
			return Column{Type: "VARIANT", Load: "PARSE_JSON(%s)", text: stringText}, nil
		}
		// Text, and the types Debezium writes as text: uuid, enums, xml,
		// network addresses, ranges, tsvector.
		return Column{Type: "TEXT", Load: "%s", text: stringText}, nil
	}
	return Column{}, fmt.Errorf("no Snowflake type holds %s", describe(schema))
}

func timeColumn(digits int, unit time.Duration) Column {
	return Column{
		Type: fmt.Sprintf("TIME(%d)", digits),
		Load: "TO_TIME(%s, '" + timeFormat(digits) + "')",
		text: func(value any) (string, error) {
			n, err := integer(value)
			if err != nil {
				return "", err
			}
			return timeText(time.Duration(n)*unit, digits)
		},
	}
}

// timeText writes a time of day, from midnight.
func timeText(since time.Duration, digits int) (string, error) {
	day := 24 * time.Hour
	switch {
	case since == day:
		since = day - time.Nanosecond
	case since < 0 || since > day:
		return "", fmt.Errorf("the time %s is not a time of day", since)
	}
	return time.Time{}.Add(since).Format(goTime(digits)), nil
}

func timestampColumn(digits int, unit time.Duration) Column {
	infinities := infiniteMicros
	if unit == time.Millisecond {
		infinities = infiniteMillis
	}
	return Column{
		Type: fmt.Sprintf("TIMESTAMP_NTZ(%d)", digits),
		Load: "TO_TIMESTAMP_NTZ(%s, '" + timestampFormat(digits) + "')",
		text: func(value any) (string, error) {
			n, err := integer(value)
			if err != nil {
				return "", err
			}
			t, ok := infinite(n, infinities)
			if !ok {
				switch unit {
				case time.Millisecond:
					t = time.UnixMilli(n)
				case time.Microsecond:
					t = time.UnixMicro(n)
				default:
					t = time.Unix(0, n)
				}
			}
			return timestampText(t.UTC(), digits)
		},
	}
}

// timestampText writes a moment within Snowflake's years.
func timestampText(t time.Time, digits int) (string, error) {
	if err := withinYears(t); err != nil {
		return "", err
	}
	return t.Format("2006-01-02 " + goTime(digits)), nil
}

func withinYears(t time.Time) error {
	if t.Year() < minSnowflakeYear || t.Year() > maxSnowflakeYear {
		return fmt.Errorf("the year %d is outside Snowflake's, %d to %d", t.Year(), minSnowflakeYear, maxSnowflakeYear)
	}
	return nil
}

// The texts of plain Avro's dates, times and timestamps, which hamba/avro
// decodes to times and durations rather than numbers.

func dayText(value any) (string, error) {
	t, ok := value.(time.Time)
	if !ok {
		return "", unexpected(value)
	}
	if err := withinYears(t); err != nil {
		return "", err
	}
	return t.Format("2006-01-02"), nil
}

func durationText(value any) (string, error) {
	since, ok := value.(time.Duration)
	if !ok {
		return "", unexpected(value)
	}
	return timeText(since, 6)
}

// instantText writes a moment in UTC, which Avro's timestamps count from.
func instantText(value any) (string, error) {
	t, ok := value.(time.Time)
	if !ok {
		return "", unexpected(value)
	}
	text, err := timestampText(t.UTC(), 6)
	if err != nil {
		return "", err
	}
	return text + " +00:00", nil
}

// localTimestampText writes a wall-clock time, which hamba/avro decodes as
// that wall clock in the process's zone.
func localTimestampText(value any) (string, error) {
	t, ok := value.(time.Time)
	if !ok {
		return "", unexpected(value)
	}
	return timestampText(time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC), 6)
}

func dateText(value any) (string, error) {
	days, err := integer(value)
	if err != nil {
		return "", err
	}
	var t time.Time
	switch InfiniteDate(days) {
	case 1:
		t = lastMoment
	case -1:
		t = firstMoment
	default:
		t = time.Unix(0, 0).UTC().AddDate(0, 0, int(days))
	}
	if err := withinYears(t); err != nil {
		return "", err
	}
	return t.Format("2006-01-02"), nil
}

func zonedTimestampText(value any) (string, error) {
	s, ok := value.(string)
	if !ok {
		return "", unexpected(value)
	}
	var t time.Time
	switch s {
	case "infinity":
		t = lastMoment
	case "-infinity":
		t = firstMoment
	default:
		var err error
		if t, err = time.Parse(time.RFC3339Nano, s); err != nil {
			return "", fmt.Errorf("the timestamp %q is not one Snowflake holds", s)
		}
	}
	text, err := timestampText(t, 6)
	if err != nil {
		return "", err
	}
	return text + t.Format(" -07:00"), nil
}

func zonedTimeText(value any) (string, error) {
	s, ok := value.(string)
	if !ok {
		return "", unexpected(value)
	}
	if s == "24:00:00Z" {
		return timeText(24*time.Hour, 6)
	}
	t, err := time.Parse("15:04:05.999999999Z07:00", s)
	if err != nil {
		return "", fmt.Errorf("the time %q is not one Snowflake holds", s)
	}
	t = t.UTC()
	return timeText(time.Duration(t.Hour())*time.Hour+time.Duration(t.Minute())*time.Minute+time.Duration(t.Second())*time.Second+time.Duration(t.Nanosecond()), 6)
}

func integerText(value any) (string, error) {
	n, err := integer(value)
	if err != nil {
		return "", err
	}
	return strconv.FormatInt(n, 10), nil
}

func integer(value any) (int64, error) {
	switch n := value.(type) {
	case int:
		return int64(n), nil
	case int32:
		return int64(n), nil
	case int64:
		return n, nil
	}
	return 0, unexpected(value)
}

// floatText writes a float exactly as it was: the shortest text that reads
// back as the same float, and Snowflake's names of the special values.
func floatText(value any) (string, error) {
	var f float64
	bits := 64
	switch v := value.(type) {
	case float32:
		f, bits = float64(v), 32
	case float64:
		f = v
	default:
		return "", unexpected(value)
	}
	switch {
	case math.IsNaN(f):
		return "NaN", nil
	case math.IsInf(f, 1):
		return "inf", nil
	case math.IsInf(f, -1):
		return "-inf", nil
	}
	return strconv.FormatFloat(f, 'g', -1, bits), nil
}

func stringText(value any) (string, error) {
	s, ok := value.(string)
	if !ok {
		return "", unexpected(value)
	}
	return s, nil
}

// variableScaleDecimal writes Debezium's VariableScaleDecimal, an unscaled
// value in big-endian two's complement and its scale, as exact text.
func variableScaleDecimal(value any) (string, error) {
	record, ok := value.(map[string]any)
	if !ok {
		return "", unexpected(value)
	}
	scale, err := integer(record["scale"])
	if err != nil {
		return "", err
	}
	unscaled, ok := record["value"].([]byte)
	if !ok {
		return "", unexpected(record["value"])
	}
	return DecimalText(unscaled, scale), nil
}

// DecimalText writes a decimal of an unscaled value in big-endian two's
// complement and a scale, which may be negative, as exact text.
func DecimalText(unscaled []byte, scale int64) string {
	n := new(big.Int).SetBytes(unscaled)
	if len(unscaled) > 0 && unscaled[0]&0x80 != 0 {
		n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(len(unscaled))*8))
	}
	if scale <= 0 {
		return n.Mul(n, new(big.Int).Exp(big.NewInt(10), big.NewInt(-scale), nil)).String()
	}
	return new(big.Rat).SetFrac(n, new(big.Int).Exp(big.NewInt(10), big.NewInt(scale), nil)).FloatString(int(scale))
}

// bitsText writes Debezium's bit strings, whose bytes hold the bits least
// significant first, as text of 0s and 1s: as wide as a bit(n)'s length,
// and for a varbit, whose length the schema does not say, without the
// leading zeros, which Debezium does not keep.
func bitsText(length string) func(any) (string, error) {
	width, err := strconv.Atoi(length)
	if err != nil || width >= math.MaxInt32 {
		width = 0
	}
	return func(value any) (string, error) {
		b, ok := value.([]byte)
		if !ok {
			return "", unexpected(value)
		}
		bigEndian := make([]byte, len(b))
		for i, octet := range b {
			bigEndian[len(b)-1-i] = octet
		}
		n := new(big.Int).SetBytes(bigEndian)
		bits := ""
		if n.Sign() > 0 {
			bits = n.Text(2)
		}
		if len(bits) < width {
			bits = strings.Repeat("0", width-len(bits)) + bits
		}
		return bits, nil
	}
}

// parameter is one of a Kafka Connect schema's parameters, which Debezium
// writes into connect.parameters, or "".
func parameter(schema avro.Schema, name string) string {
	withProps, ok := schema.(interface{ Prop(string) any })
	if !ok {
		return ""
	}
	parameters, ok := withProps.Prop("connect.parameters").(map[string]any)
	if !ok || parameters[name] == nil {
		return ""
	}
	return fmt.Sprint(parameters[name])
}

// geometryText writes Debezium's geometry, whose wkb field is its
// well-known binary, as hexadecimal, after its SRID and a semicolon if
// withSRID.
func geometryText(value any, withSRID bool) (string, error) {
	record, ok := value.(map[string]any)
	if !ok {
		return "", unexpected(value)
	}
	wkb, ok := unwrapBytes(record["wkb"])
	if !ok {
		return "", errors.New("the geometry has no well-known binary")
	}
	text := strings.ToUpper(hex.EncodeToString(wkb))
	if !withSRID {
		return text, nil
	}
	var srid int64
	if value := unwrapInt(record["srid"]); value != nil {
		var err error
		if srid, err = integer(value); err != nil {
			return "", err
		}
	}
	return strconv.FormatInt(srid, 10) + ";" + text, nil
}

func unwrapInt(value any) any {
	if wrapped, ok := value.(map[string]any); ok && len(wrapped) == 1 {
		return wrapped["int"]
	}
	return value
}

func unwrapBytes(value any) ([]byte, bool) {
	if wrapped, ok := value.(map[string]any); ok && len(wrapped) == 1 {
		value = wrapped["bytes"]
	}
	b, ok := value.([]byte)
	return b, ok
}

// jsonValue converts an array's element to the JSON value it is in the
// array's text: numbers as numbers, exactly, and everything else as its
// column's text. With a nil value, it only says whether it can.
func jsonValue(schema avro.Schema, value any) (any, error) {
	column, err := mapping(schema)
	if err != nil {
		return nil, err
	}
	if _, ok := schema.(*avro.ArraySchema); ok {
		return nil, errors.New("no Snowflake type holds arrays of arrays")
	}
	if value == nil {
		return nil, nil
	}
	text, err := column.text(value)
	if err != nil {
		return nil, err
	}
	switch {
	case strings.HasPrefix(column.Type, "NUMBER"):
		return json.Number(text), nil
	case column.Type == "BOOLEAN":
		return text == "true", nil
	case column.Type == "VARIANT":
		return json.RawMessage(text), nil
	case column.Type == "FLOAT" && !strings.ContainsAny(text, "inN"):
		return json.Number(text), nil
	}
	return text, nil
}

// fixedColumn lands a fixed as binary, or as a number when it holds a
// decimal.
func fixedColumn(schema *avro.FixedSchema) (Column, error) {
	switch logical := schema.Logical().(type) {
	case *avro.DecimalLogicalSchema:
		return decimalColumn(schema, logical), nil
	case nil:
		return Column{Type: "BINARY", Load: "TO_BINARY(%s, 'HEX')", text: func(value any) (string, error) {
			// hamba/avro decodes a fixed to an array of its size.
			array := reflect.ValueOf(value)
			if array.Kind() != reflect.Array || array.Type().Elem().Kind() != reflect.Uint8 {
				return "", unexpected(value)
			}
			b := make([]byte, array.Len())
			reflect.Copy(reflect.ValueOf(b), array)
			return hexText(b), nil
		}}, nil
	}
	return Column{}, fmt.Errorf("no Snowflake type holds %s, a %s", describe(schema), schema.Logical().Type())
}

func hexText(b []byte) string { return strings.ToUpper(hex.EncodeToString(b)) }

// variantColumn lands a map or a record as JSON: an object of its values,
// each as its own column would land it, with arrays and objects nested.
func variantColumn(schema avro.Schema) (Column, error) {
	if err := variantHolds(schema, map[string]bool{}); err != nil {
		return Column{}, err
	}
	return Column{Type: "VARIANT", Load: "PARSE_JSON(%s)", text: func(value any) (string, error) {
		converted, err := variantValue(schema, value)
		if err != nil {
			return "", err
		}
		return marshalJSON(converted)
	}}, nil
}

// variantHolds says why a VARIANT cannot hold a schema's values, or nil.
// Checked holds the records already being checked, as a record may hold
// itself.
func variantHolds(schema avro.Schema, checked map[string]bool) error {
	switch s := nonNull(schema).(type) {
	case *avro.RecordSchema:
		if debeziumType(s.FullName()) {
			_, err := mapping(s)
			return err
		}
		if checked[s.FullName()] {
			return nil
		}
		checked[s.FullName()] = true
		for _, field := range s.Fields() {
			if err := variantHolds(field.Type(), checked); err != nil {
				return fmt.Errorf("field %s: %w", field.Name(), err)
			}
		}
		return nil
	case *avro.MapSchema:
		return variantHolds(s.Values(), checked)
	case *avro.ArraySchema:
		return variantHolds(s.Items(), checked)
	case *avro.NullSchema:
		return nil
	}
	_, err := mapping(nonNull(schema))
	return err
}

// variantValue converts a value of a VARIANT to the JSON value it is in the
// column's text.
func variantValue(schema avro.Schema, value any) (any, error) {
	value = unwrap(schema, value)
	schema = nonNull(schema)
	if value == nil {
		return nil, nil
	}
	switch s := schema.(type) {
	case *avro.RecordSchema:
		if debeziumType(s.FullName()) {
			break
		}
		fields, ok := value.(map[string]any)
		if !ok {
			return nil, unexpected(value)
		}
		object := make(map[string]any, len(s.Fields()))
		for _, field := range s.Fields() {
			inner, ok := fields[field.Name()]
			if !ok {
				return nil, fmt.Errorf("field %s: a record without it", field.Name())
			}
			converted, err := variantValue(field.Type(), inner)
			if err != nil {
				return nil, fmt.Errorf("field %s: %w", field.Name(), err)
			}
			object[field.Name()] = converted
		}
		return object, nil
	case *avro.MapSchema:
		values, ok := value.(map[string]any)
		if !ok {
			return nil, unexpected(value)
		}
		object := make(map[string]any, len(values))
		for key, inner := range values {
			converted, err := variantValue(s.Values(), inner)
			if err != nil {
				return nil, err
			}
			object[key] = converted
		}
		return object, nil
	case *avro.ArraySchema:
		items, ok := value.([]any)
		if !ok {
			return nil, unexpected(value)
		}
		array := make([]any, len(items))
		for i, item := range items {
			converted, err := variantValue(s.Items(), item)
			if err != nil {
				return nil, err
			}
			array[i] = converted
		}
		return array, nil
	}
	return jsonValue(schema, value)
}

func marshalJSON(value any) (string, error) {
	b, err := json.Marshal(value)
	return string(b), err
}

func unexpected(value any) error {
	return fmt.Errorf("a value of the Go type %T, which its schema does not decode to", value)
}
