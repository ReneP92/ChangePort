package sink

import (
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
	// did not send (Change.Unsent), and a delete's other than its key.
	Unchanged []string
}

// Fold folds a batch of a table's changes, in their order and all of one
// table, into each key's latest change, in the order of the keys' first
// changes. A column that a change does not have, as Postgres did not send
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
			field := change.Table.Fields[i]
			value, ok := change.Row[field]
			if !ok || slices.Contains(change.Unsent, field) || change.Op == OpDelete && !isKey(change.Table, i) {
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
