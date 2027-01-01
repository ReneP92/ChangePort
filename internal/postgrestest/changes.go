package postgrestest

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// Change is a row's change, as a slot of pgoutput, the plugin the sources
// use, publishes it.
type Change struct {
	// XID is the lower half of the transaction's ID.
	XID uint32
	// Table is the table's schema.name, and Op I, U or D.
	Table string
	Op    byte
	// Old has the row before an update that changed its replica identity,
	// or a delete, and New the one after an insert or an update: each only
	// the columns given, with their texts.
	Old, New map[string]string
}

// relation is a table, as a Relation message tells it.
type relation struct {
	table   string
	columns []string
}

// Changes takes the changes of a publication's tables from a slot of
// pgoutput, in the order they committed.
func Changes(t *testing.T, conn *pgx.Conn, slot, publication string) []Change {
	t.Helper()
	rows, err := conn.Query(t.Context(), `SELECT data FROM pg_logical_slot_get_binary_changes($1::text::name, NULL, NULL, 'proto_version', '1', 'publication_names', $2::text)`, slot, publication)
	if err != nil {
		t.Fatal(err)
	}
	messages, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		t.Fatal(err)
	}
	var xid uint32
	var changes []Change
	relations := map[uint32]relation{}
	for _, message := range messages {
		kind, rest := message[0], message[1:]
		switch kind {
		case 'B':
			// The position and the time of the commit, then the transaction.
			xid = binary.BigEndian.Uint32(rest[16:])
		case 'R':
			relations[binary.BigEndian.Uint32(rest)] = readRelation(rest[4:])
		case 'I', 'U', 'D':
			r := relations[binary.BigEndian.Uint32(rest)]
			change := Change{XID: xid, Table: r.table, Op: kind}
			for rest = rest[4:]; len(rest) > 0; {
				tuple := rest[0]
				var row map[string]string
				row, rest = readRow(rest[1:], r.columns)
				if tuple == 'N' {
					change.New = row
				} else {
					change.Old = row
				}
			}
			changes = append(changes, change)
		}
	}
	return changes
}

// readRelation reads a table's schema and name, its replica identity, and by
// column its flags, name, type and type modifier.
func readRelation(rest []byte) relation {
	schema, rest, _ := bytes.Cut(rest, []byte{0})
	name, rest, _ := bytes.Cut(rest, []byte{0})
	r := relation{table: strings.Join([]string{string(schema), string(name)}, "."), columns: make([]string, binary.BigEndian.Uint16(rest[1:]))}
	rest = rest[3:]
	for i := range r.columns {
		column, after, _ := bytes.Cut(rest[1:], []byte{0})
		r.columns[i], rest = string(column), after[8:]
	}
	return r
}

// readRow reads a row: how many columns it has, and of each whether it is
// given, and then its text with its length.
func readRow(rest []byte, columns []string) (row map[string]string, after []byte) {
	row = map[string]string{}
	rest = rest[2:]
	for _, column := range columns {
		if rest[0] != 't' {
			rest = rest[1:]
			continue
		}
		end := 5 + binary.BigEndian.Uint32(rest[1:])
		row[column], rest = string(rest[5:end]), rest[end:]
	}
	return row, rest
}
