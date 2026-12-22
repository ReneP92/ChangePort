package sink

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ReneP92/changeport/internal/snowflake"
)

// columnsOf is a table of columns, each name:type, keyed by the first.
func columnsOf(columns ...string) *Table {
	t := &Table{Key: []int{0}}
	for _, c := range columns {
		name, typ, _ := strings.Cut(c, ":")
		t.Columns = append(t.Columns, snowflake.Column{Name: name, Type: typ})
		t.Fields = append(t.Fields, strings.ToLower(name))
	}
	return t
}

// warehouseOf is the warehouse table a table's columns created.
func warehouseOf(t *Table) warehouseTable {
	w := warehouseTable{columns: map[string]string{}, own: map[string]bool{}}
	for _, c := range t.Columns {
		w.columns[c.Name], w.names, w.own[c.Name] = c.Type, append(w.names, c.Name), true
	}
	for _, i := range t.Key {
		w.key = append(w.key, t.Columns[i].Name)
	}
	return w
}

func names(columns []snowflake.Column) []string {
	n := make([]string, len(columns))
	for i, c := range columns {
		n[i] = c.Name + ":" + c.Type
	}
	return n
}

func TestTheWarehouseTableFollowsItsSourceTable(t *testing.T) {
	warehouse := warehouseOf(columnsOf("ID:NUMBER(38,0)", "AMOUNT:NUMBER(10,2)", "NOTE:TEXT", "AT:TIMESTAMP_NTZ(6)"))
	for _, c := range []struct {
		name         string
		table        *Table
		add, widen   []string
		drop         []string
		cannotFollow string
	}{
		{name: "the same columns", table: columnsOf("ID:NUMBER(38,0)", "AMOUNT:NUMBER(10,2)", "NOTE:TEXT", "AT:TIMESTAMP_NTZ(6)")},
		{
			name:  "an added column",
			table: columnsOf("ID:NUMBER(38,0)", "AMOUNT:NUMBER(10,2)", "NOTE:TEXT", "AT:TIMESTAMP_NTZ(6)", "SKU:TEXT"),
			add:   []string{"SKU:TEXT"},
		},
		// Dropped columns stay, marked, their new rows null.
		{name: "a dropped column", table: columnsOf("ID:NUMBER(38,0)", "AMOUNT:NUMBER(10,2)", "AT:TIMESTAMP_NTZ(6)"), drop: []string{"NOTE"}},
		{
			name:  "a numeric of more digits",
			table: columnsOf("ID:NUMBER(38,0)", "AMOUNT:NUMBER(14,2)", "NOTE:TEXT", "AT:TIMESTAMP_NTZ(6)"),
			widen: []string{"AMOUNT:NUMBER(14,2)"},
		},
		// The warehouse's NUMBER(10,2) holds every NUMBER(8,2).
		{name: "a numeric of fewer digits", table: columnsOf("ID:NUMBER(38,0)", "AMOUNT:NUMBER(8,2)", "NOTE:TEXT", "AT:TIMESTAMP_NTZ(6)")},
		{
			name:         "a numeric of another scale",
			table:        columnsOf("ID:NUMBER(38,0)", "AMOUNT:NUMBER(12,4)", "NOTE:TEXT", "AT:TIMESTAMP_NTZ(6)"),
			cannotFollow: "its column AMOUNT is NUMBER(10,2) in the warehouse table and now NUMBER(12,4) in the source table, which Snowflake cannot change in place, as it changes no number's scale: resync the table",
		},
		{
			name:         "a numeric now text",
			table:        columnsOf("ID:NUMBER(38,0)", "AMOUNT:TEXT", "NOTE:TEXT", "AT:TIMESTAMP_NTZ(6)"),
			cannotFollow: "its column AMOUNT is NUMBER(10,2) in the warehouse table and now TEXT in the source table, which Snowflake cannot change in place: resync the table",
		},
		{
			name:         "a timestamp now with a zone",
			table:        columnsOf("ID:NUMBER(38,0)", "AMOUNT:NUMBER(10,2)", "NOTE:TEXT", "AT:TIMESTAMP_TZ(6)"),
			cannotFollow: "its column AT is TIMESTAMP_NTZ(6) in the warehouse table and now TIMESTAMP_TZ(6) in the source table, which Snowflake cannot change in place: resync the table",
		},
		{
			name:         "another primary key",
			table:        &Table{Columns: columnsOf("ID:NUMBER(38,0)", "AMOUNT:NUMBER(10,2)", "NOTE:TEXT", "AT:TIMESTAMP_NTZ(6)").Columns, Key: []int{0, 2}},
			cannotFollow: "its primary key is (ID) in the warehouse table and now (ID, NOTE) in the source table, which the warehouse table cannot follow: resync the table",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan, err := evolve(warehouse, c.table, false)
			if c.cannotFollow != "" {
				if !errors.Is(err, ErrCannotEvolve) || !strings.HasSuffix(err.Error(), ": "+c.cannotFollow) {
					t.Fatalf("err = %v, want it cannot follow: %s", err, c.cannotFollow)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(names(plan.add), c.add) || !slices.Equal(names(plan.widen), c.widen) || !slices.Equal(plan.drop, c.drop) {
				t.Errorf("adds %v, widens %v and drops %v, want %v, %v and %v", names(plan.add), names(plan.widen), plan.drop, c.add, c.widen, c.drop)
			}
		})
	}
}

// A column dropped and added again stops the table: its rows unchanged
// since hold old values, where Postgres has none. A column marked dropped
// is not marked again, and the customer's own columns, and Changeport's,
// are no source table's.
func TestDroppedColumns(t *testing.T) {
	warehouse := warehouseOf(columnsOf("ID:NUMBER(38,0)", "NOTE:TEXT", "MINE:TEXT", "_CHANGEPORT_DELETED:BOOLEAN"))
	warehouse.dropped = []string{"NOTE"}
	delete(warehouse.own, "NOTE")
	delete(warehouse.own, "MINE")
	if plan, err := evolve(warehouse, columnsOf("ID:NUMBER(38,0)"), false); err != nil || !plan.empty() {
		t.Errorf("plan %+v, %v, want nothing to do", plan, err)
	}
	_, err := evolve(warehouse, columnsOf("ID:NUMBER(38,0)", "NOTE:TEXT"), false)
	if want := "its column NOTE was dropped from the source table and added again, so the warehouse table's rows unchanged since hold values Postgres no longer has: resync the table"; !errors.Is(err, ErrCannotEvolve) || !strings.HasSuffix(err.Error(), want) {
		t.Errorf("err = %v, want %s", err, want)
	}
}

// A key of the same columns in another order merges the same.
func TestAKeyInAnotherOrderIsTheSameKey(t *testing.T) {
	table := columnsOf("A:NUMBER(38,0)", "B:NUMBER(38,0)")
	table.Key = []int{0, 1}
	warehouse := warehouseOf(table)
	warehouse.key = []string{"B", "A"}
	if plan, err := evolve(warehouse, table, false); err != nil || !plan.empty() {
		t.Errorf("plan %+v, %v", plan, err)
	}
}

func TestTheStatusSaysWhichColumnsHoldNull(t *testing.T) {
	for added, want := range map[string]string{
		"":         "",
		"SKU":      "Rows unchanged since the column SKU was added hold null in it: resync the table to fill it.",
		"SKU,SIZE": "Rows unchanged since the columns SKU and SIZE were added hold null in them: resync the table to fill them.",
		"A,B,C":    "Rows unchanged since the columns A, B and C were added hold null in them: resync the table to fill them.",
	} {
		var columns []string
		if added != "" {
			columns = strings.Split(added, ",")
		}
		if got := addedNote(columns); got != want {
			t.Errorf("added %q: %q, want %q", added, got, want)
		}
	}
}
