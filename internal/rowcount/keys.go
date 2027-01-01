package rowcount

import (
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/ReneP92/changeport/internal/snowflake"
)

// KeyOf returns the key of a row of the table's topic, decoded from Avro,
// whose message is keyed by the given fields. It returns ErrTableChanged if
// they are not the key's columns: the message is from before or after the
// table got another key.
func KeyOf(shape TableShape, fields []string, row map[string]any) (Key, error) {
	if len(fields) != len(shape.Key) {
		return nil, ErrTableChanged
	}
	key := make(Key, len(fields))
	for i, column := range shape.Key {
		if fields[i] != avroName(column.Name) {
			return nil, ErrTableChanged
		}
		text, ok := keyText(column.Type, row[fields[i]])
		if !ok {
			return nil, fmt.Errorf("%w: a %T for its key's column %s of type %s", ErrTableChanged, row[fields[i]], column.Name, column.Type)
		}
		key[i] = text
	}
	return key, nil
}

// avroName is a column's name as Debezium writes it in Avro's schemas
// (field.name.adjustment.mode), which allow letters, digits and underscores,
// and no digit at the start.
func avroName(column string) string {
	name := strings.Map(func(r rune) rune {
		if r == '_' || r >= '0' && r <= '9' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' {
			return r
		}
		return '_'
	}, column)
	if name != "" && name[0] >= '0' && name[0] <= '9' {
		name = "_" + name
	}
	return name
}

// keyText writes a value of a key's column as Postgres reads it, or returns
// false for one that is none of the column's type.
func keyText(columnType string, value any) (string, bool) {
	switch columnType {
	case "int2", "int4", "int8":
		n, ok := integer(value)
		return strconv.FormatInt(n, 10), ok
	case "text", "varchar", "bpchar", "uuid":
		text, ok := value.(string)
		return text, ok
	case "date":
		days, ok := integer(value)
		return dateText(days), ok
	case "numeric":
		return numericText(value)
	}
	return "", false
}

func integer(value any) (int64, bool) {
	switch n := value.(type) {
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	}
	return 0, false
}

func dateText(days int64) string {
	switch snowflake.InfiniteDate(days) {
	case 1:
		return "infinity"
	case -1:
		return "-infinity"
	}
	date := time.Unix(0, 0).UTC().AddDate(0, 0, int(days))
	if year := date.Year(); year <= 0 {
		// There is no year 0: 1 BC comes before the year 1.
		return fmt.Sprintf("%04d-%02d-%02d BC", 1-year, date.Month(), date.Day())
	}
	return fmt.Sprintf("%04d-%02d-%02d", date.Year(), date.Month(), date.Day())
}

// numericText writes a numeric with the scale of its type, or one without,
// which has the scale of each value beside it.
func numericText(value any) (string, bool) {
	if n, ok := value.(*big.Rat); ok {
		digits, exact := n.FloatPrec()
		return n.FloatString(digits), exact
	}
	record, ok := value.(map[string]any)
	if !ok {
		return "", false
	}
	scale, ok := integer(record["scale"])
	unscaled, isBytes := record["value"].([]byte)
	if !ok || !isBytes {
		return "", false
	}
	return snowflake.DecimalText(unscaled, scale), true
}
