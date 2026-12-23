package sink

import (
	"bytes"
	"crypto/md5" //nolint:gosec // G501: Java's name-based UUID, not a hash for security
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Row is a key's latest change in a batch, as the batch table loads it.
type Row struct {
	// Offset is the latest change's offset, in Partition.
	Offset    int64
	Partition int32
	// Deleted reports whether the latest change deleted the row.
	Deleted bool
	// CommittedAt is when the latest change committed.
	CommittedAt time.Time
	// Texts are the columns' texts, as their Load reads them, nil for null,
	// in the table's order.
	Texts []*string
	// Unchanged are the warehouse names of the columns no change of the
	// batch gave a value, which keep the warehouse table's: those Postgres
	// did not log, as it keeps a large value apart and an update that
	// leaves it alone does not log it, and a delete's other than its key.
	Unchanged []string
}

// Fold folds a batch of a table's changes, in their order and all of one
// table, into each key's latest change, in the order of the keys' first
// changes. A column that a change does not have, as Postgres did not log
// it, takes its value from the key's latest earlier change of the batch
// that has it; a delete keeps the row's last values of the batch. Each
// change's values are read as its own schema has them, which a batch's
// other versions may not, though they land alike.
func Fold(table *Table, changes []Change) ([]Row, error) {
	type state struct {
		row Row
		// known are the columns' values the batch has, by index.
		known map[int]*string
	}
	keys := map[string]*state{}
	var order []string
	for _, change := range changes {
		key, err := keyOf(change)
		if err != nil {
			return nil, err
		}
		s, ok := keys[key]
		if !ok {
			s = &state{known: map[int]*string{}}
			keys[key], order = s, append(order, key)
		} else if s.row.Partition != change.Partition {
			return nil, &ChangeError{At: change.place(), Err: ErrKeyMoved}
		}
		s.row.Offset, s.row.Partition, s.row.CommittedAt, s.row.Deleted = change.Offset, change.Partition, change.CommittedAt, change.Op == OpDelete
		for i, column := range change.Table.Columns {
			value, ok := change.Row[change.Table.Fields[i]]
			if !ok || change.Table.Placeholders && unavailable(value) || change.Op == OpDelete && !isKey(change.Table, i) {
				continue
			}
			text, err := column.Text(value)
			if err != nil {
				return nil, &ChangeError{At: change.place(), Err: err}
			}
			s.known[i] = text
		}
	}
	rows := make([]Row, len(order))
	for n, key := range order {
		s := keys[key]
		row := s.row
		row.Texts = make([]*string, len(table.Columns))
		for i, column := range table.Columns {
			text, ok := s.known[i]
			if !ok {
				row.Unchanged = append(row.Unchanged, column.Name)
				continue
			}
			row.Texts[i] = text
		}
		rows[n] = row
	}
	return rows, nil
}

// ChangeError is a change a batch cannot hold, such as one of a value
// Snowflake's type does not.
type ChangeError struct {
	At  Place
	Err error
}

func (e *ChangeError) Error() string {
	return fmt.Sprintf("the change at %s: %v", e.At, e.Err)
}

func (e *ChangeError) Unwrap() error { return e.Err }

// ErrKeyMoved is a key whose changes are in more than one partition of its
// topic, whose writers do not hash keys alike: their order is lost, as
// Kafka orders a partition's messages alone. The table stops.
var ErrKeyMoved = errors.New("a key moved to another partition")

func isKey(table *Table, i int) bool { return slices.Contains(table.Key, i) }

// keyOf is a change's key, its key columns' texts.
func keyOf(change Change) (string, error) {
	table := change.Table
	parts := make([]string, len(table.Key))
	for n, i := range table.Key {
		text, err := table.Columns[i].Text(change.Row[table.Fields[i]])
		if err != nil {
			return "", &ChangeError{At: change.place(), Err: err}
		}
		if text == nil {
			return "", &ChangeError{At: change.place(), Err: fmt.Errorf("no value of its key's column %s", table.Columns[i].Name)}
		}
		parts[n] = *text
	}
	return strings.Join(parts, "\x00"), nil
}

// placeholder is what Debezium writes for a value Postgres did not log
// (unavailable.value.placeholder, by default).
const placeholder = "__debezium_unavailable_value"

var (
	// placeholderUUID is Debezium's placeholder in a uuid[]: Java's
	// UUID.nameUUIDFromBytes of the placeholder.
	placeholderUUID = nameUUID([]byte(placeholder))
	// placeholderNumbers is Debezium's placeholder in an int[] or a
	// bigint[]: the placeholder's bytes, each as a number.
	placeholderNumbers = func() []int64 {
		numbers := make([]int64, len(placeholder))
		for i := range len(placeholder) {
			numbers[i] = int64(placeholder[i])
		}
		return numbers
	}()
)

// unavailable reports whether a value is Debezium's placeholder for one
// Postgres did not log, in any of the forms its UnchangedToastedPlaceholder
// gives: the text, its bytes, a list of either or of its UUID, a list of
// its bytes as numbers, or an hstore of the text as key and value.
func unavailable(value any) bool {
	value = unwrapBranch(value)
	switch v := value.(type) {
	case string:
		return v == placeholder
	case []byte:
		return bytes.Equal(v, []byte(placeholder))
	case map[string]any:
		return len(v) == 1 && unwrapBranch(v[placeholder]) == placeholder
	case []any:
		if len(v) == 1 {
			item := unwrapBranch(v[0])
			if s, ok := item.(string); ok {
				return s == placeholder || s == placeholderUUID
			}
			b, ok := item.([]byte)
			return ok && bytes.Equal(b, []byte(placeholder))
		}
		if len(v) != len(placeholderNumbers) {
			return false
		}
		for i, item := range v {
			if n, ok := number(unwrapBranch(item)); !ok || n != placeholderNumbers[i] {
				return false
			}
		}
		return true
	}
	return false
}

// unwrapBranch is a union's value, which the decoder keeps under its
// branch's name, such as {"string": "..."}.
func unwrapBranch(value any) any {
	if wrapped, ok := value.(map[string]any); ok && len(wrapped) == 1 {
		for branch, inner := range wrapped {
			if branch != placeholder {
				return inner
			}
		}
	}
	return value
}

func number(value any) (int64, bool) {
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

// nameUUID is Java's UUID.nameUUIDFromBytes: version 3, of the MD5 of name.
func nameUUID(name []byte) string {
	sum := md5.Sum(name) //nolint:gosec // G401: as Java computes it
	sum[6] = sum[6]&0x0f | 0x30
	sum[8] = sum[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", sum[0:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16])
}
