package sink

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/ReneP92/changeport/internal/snowflake"
)

// ErrCannotEvolve is a change of a source table's columns its warehouse
// table cannot follow in place, such as a changed primary key: the table
// stops until it is resynced.
var ErrCannotEvolve = errors.New("the warehouse table cannot follow the source table")

// The comments the sink gives a warehouse table's columns as the source
// table changes, which it reads back by their first words, so that a
// later wording still reads as the same:
//   - addedComment, of a column added after the table was created, which
//     its rows unchanged since hold null in, as Postgres fills an added
//     column without logging the rows; the table's status says so;
//   - droppedComment, of a column the source table dropped, which rows
//     changed since hold null in, or the value they had. Should the source
//     table gain the column again, the rows unchanged since would hold
//     values Postgres no longer has, so the table stops instead.
const (
	addedPrefix    = "Changeport added this column"
	addedComment   = addedPrefix + " when the source table gained it. Rows unchanged since then hold null in it, until the table is resynced."
	droppedPrefix  = "Changeport saw the source table drop this column"
	droppedComment = droppedPrefix + ". Rows changed since then hold null in it, or the value they had."
)

// warehouseTable is a warehouse table as Snowflake has it.
type warehouseTable struct {
	// table is its name.
	table string
	// columns are the columns' types, as Type writes them, by name.
	columns map[string]string
	// names are the columns' names, in the table's order.
	names []string
	// key are the primary key's columns, in the key's order.
	key []string
	// added and dropped are the columns the sink added after creating the
	// table, and those the source table dropped, by their comments, in the
	// table's order; own are those of no comment of the sink's.
	added, dropped []string
	own            map[string]bool
}

// shape returns a warehouse table's columns and primary key, or false if
// the destination's schema has no such table.
func (s *Session) shape(ctx context.Context, name string) (warehouseTable, bool, error) {
	rows, err := s.conn.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, DATETIME_PRECISION, COMMENT
FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`, name)
	if err != nil {
		return warehouseTable{}, false, fmt.Errorf("read the columns of %s: %w", name, err)
	}
	defer func() { _ = rows.Close() }()
	table := warehouseTable{table: name, columns: map[string]string{}, own: map[string]bool{}}
	for rows.Next() {
		var column, dataType string
		var precision, scale, datetime sql.NullInt64
		var comment sql.NullString
		if err := rows.Scan(&column, &dataType, &precision, &scale, &datetime, &comment); err != nil {
			return warehouseTable{}, false, err
		}
		table.columns[column] = informationSchemaType(dataType, precision, scale, datetime)
		table.names = append(table.names, column)
		switch {
		case strings.HasPrefix(comment.String, addedPrefix):
			table.added = append(table.added, column)
		case strings.HasPrefix(comment.String, droppedPrefix):
			table.dropped = append(table.dropped, column)
		case comment.String != "":
			// The customer's comment, which the sink leaves alone.
		default:
			table.own[column] = true
		}
	}
	if err := rows.Err(); err != nil {
		return warehouseTable{}, false, err
	}
	if len(table.names) == 0 {
		return warehouseTable{}, false, nil
	}
	if table.key, err = s.primaryKey(ctx, name); err != nil {
		return warehouseTable{}, false, err
	}
	return table, true, nil
}

// exists reports whether the destination's schema has a warehouse table.
func (s *Session) exists(ctx context.Context, name string) (bool, error) {
	var n int
	err := s.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = ?", name).Scan(&n)
	return n > 0, err
}

// addedColumns returns the columns the sink added to each of the
// destination's warehouse tables after creating it, by table, in one query
// for all of them.
func (s *Session) addedColumns(ctx context.Context) (map[string][]string, error) {
	rows, err := s.conn.QueryContext(ctx, `SELECT TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND STARTSWITH(COMMENT, ?) ORDER BY TABLE_NAME, ORDINAL_POSITION`, addedPrefix)
	if err != nil {
		return nil, fmt.Errorf("read the added columns: %w", err)
	}
	defer func() { _ = rows.Close() }()
	added := map[string][]string{}
	for rows.Next() {
		var table, column string
		if err := rows.Scan(&table, &column); err != nil {
			return nil, err
		}
		added[table] = append(added[table], column)
	}
	return added, rows.Err()
}

// primaryKey returns the columns of a table's primary key, in its order.
func (s *Session) primaryKey(ctx context.Context, name string) ([]string, error) {
	rows, err := s.conn.QueryContext(ctx, "SHOW PRIMARY KEYS IN TABLE "+snowflake.Identifier(name))
	if err != nil {
		return nil, fmt.Errorf("read the primary key of %s: %w", name, err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	columnName, sequence := slices.Index(columns, "column_name"), slices.Index(columns, "key_sequence")
	if columnName < 0 || sequence < 0 {
		return nil, fmt.Errorf("SHOW PRIMARY KEYS gave the columns %v", columns)
	}
	type part struct {
		name     string
		sequence int
	}
	var parts []part
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(values[sequence].String)
		if err != nil {
			return nil, fmt.Errorf("the key sequence %q: %w", values[sequence].String, err)
		}
		parts = append(parts, part{values[columnName].String, n})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(parts, func(a, b part) int { return a.sequence - b.sequence })
	key := make([]string, len(parts))
	for i, p := range parts {
		key[i] = p.name
	}
	return key, nil
}

// informationSchemaType writes a column's type as the type mapping does
// (snowflake.Column's Type), from what INFORMATION_SCHEMA says of it.
func informationSchemaType(dataType string, precision, scale, datetime sql.NullInt64) string {
	switch dataType {
	case "NUMBER":
		return fmt.Sprintf("NUMBER(%d,%d)", precision.Int64, scale.Int64)
	case "TIME", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ":
		return fmt.Sprintf("%s(%d)", dataType, datetime.Int64)
	}
	return dataType
}

// numberType matches a NUMBER's precision and scale.
var numberType = regexp.MustCompile(`^NUMBER\((\d+),(\d+)\)$`)

// evolution is how a warehouse table changes to take a table's columns.
type evolution struct {
	// add are the columns to add.
	add []snowflake.Column
	// widen are the NUMBER columns whose precision grows, as their new
	// type has it.
	widen []snowflake.Column
	// drop are the columns the source table dropped, which the sink marks
	// as such; they stay.
	drop []string
}

func (e evolution) empty() bool { return len(e.add) == 0 && len(e.widen) == 0 && len(e.drop) == 0 }

// evolve plans how a warehouse table follows its source table's columns
// as a batch has them, or says why it cannot, as ErrCannotEvolve. A
// column the source dropped stays, marked, its new rows null. A column
// whose type the warehouse's holds every value of stays as it is, as a
// NUMBER of fewer digits does; one Snowflake can widen in place, a NUMBER
// of more digits at the same scale, widens; any other change of type
// cannot be followed, as Snowflake changes no scale or timestamp's
// precision and no type to another, and neither can a dropped column
// added again. Of a topic of several partitions, whose batches may each
// hold another version of the topic's schemas, as one partition is read
// past a new version while another still holds the one before, a batch
// lacking a column marks it dropped no more than one having it adds it
// again: its rows keep their values in it.
func evolve(warehouse warehouseTable, table *Table, partitioned bool) (evolution, error) {
	key := make([]string, len(table.Key))
	for i, column := range table.Key {
		key[i] = table.Columns[column].Name
	}
	if !slices.Equal(sorted(key), sorted(warehouse.key)) {
		return evolution{}, fmt.Errorf("%w: its primary key is (%s) in the warehouse table and now (%s) in the source table, which the warehouse table cannot follow: resync the table",
			ErrCannotEvolve, strings.Join(warehouse.key, ", "), strings.Join(key, ", "))
	}
	var e evolution
	for _, column := range table.Columns {
		have, ok := warehouse.columns[column.Name]
		switch {
		case !ok:
			e.add = append(e.add, column)
			continue
		case slices.Contains(warehouse.dropped, column.Name) && !partitioned:
			return evolution{}, fmt.Errorf("%w: its column %s was dropped from the source table and added again, so the warehouse table's rows unchanged since hold values Postgres no longer has: resync the table",
				ErrCannotEvolve, column.Name)
		case have == column.Type:
			continue
		}
		wider, cannot := widened(have, column.Type)
		if cannot != "" {
			return evolution{}, fmt.Errorf("%w: its column %s is %s in the warehouse table and now %s in the source table, which %s: resync the table",
				ErrCannotEvolve, column.Name, have, column.Type, cannot)
		}
		if wider {
			e.widen = append(e.widen, column)
		}
	}
	for _, name := range warehouse.names {
		gone := !slices.ContainsFunc(table.Columns, func(c snowflake.Column) bool { return c.Name == name })
		// Changeport's own columns, and the customer's, are no source
		// table's.
		ours := warehouse.own[name] || slices.Contains(warehouse.added, name)
		if gone && ours && !partitioned && !strings.HasPrefix(name, metadataPrefix) {
			e.drop = append(e.drop, name)
		}
	}
	return e, nil
}

// metadataPrefix starts the names of the columns Changeport adds to every
// table, which no source table's column takes (snowflake.WarehouseName).
const metadataPrefix = "_CHANGEPORT_"

// widened reports whether a column of type have must widen to hold the
// values of type want, which it can, or else says why it cannot.
func widened(have, want string) (wider bool, cannot string) {
	h, w := numberType.FindStringSubmatch(have), numberType.FindStringSubmatch(want)
	if h == nil || w == nil {
		return false, "Snowflake cannot change in place"
	}
	if h[2] != w[2] {
		return false, "Snowflake cannot change in place, as it changes no number's scale"
	}
	hp, _ := strconv.Atoi(h[1])
	wp, _ := strconv.Atoi(w[1])
	return wp > hp, ""
}

func sorted(s []string) []string {
	s = slices.Clone(s)
	slices.Sort(s)
	return s
}

// Evolve changes a warehouse table to take a table's columns, as evolve
// plans it from the table as Snowflake has it then, and returns the table
// as it then is. Snowflake commits each change at once, outside any
// transaction, and a second sink may make the same change meanwhile: a
// change that fails is planned again from the table as it then is, which
// finds it made. Every plan comes from the table as it is, so that a sink
// that read it long ago never narrows a column another widened. A table
// made before tables had their partition column gets it first.
func (s *Session) Evolve(ctx context.Context, name string, table *Table, partitioned bool) (warehouseTable, error) {
	var changeErr error
	for attempt := 1; ; attempt++ {
		warehouse, found, err := s.shape(ctx, name)
		if err != nil {
			return warehouseTable{}, err
		}
		if !found {
			return warehouseTable{}, fmt.Errorf("the warehouse table %s is gone", name)
		}
		if warehouse, err = s.withPartitionColumn(ctx, warehouse); err != nil {
			return warehouseTable{}, err
		}
		plan, err := evolve(warehouse, table, partitioned)
		if err != nil || plan.empty() {
			return warehouse, err
		}
		if attempt > 3 {
			return warehouseTable{}, cmp.Or(changeErr, fmt.Errorf("the warehouse table %s still differs from its source table after changing it", name))
		}
		changeErr = s.change(ctx, name, plan)
	}
}

// withPartitionColumn adds the partition column to a warehouse table or a
// copy made before they had it, which fills its rows with partition 0's,
// the one partition of the topics before, and returns the table as it then
// is. Snowflake refuses ADD COLUMN IF NOT EXISTS of a column the table has,
// so a second sink adding it at once fails, and finds it added.
func (s *Session) withPartitionColumn(ctx context.Context, table warehouseTable) (warehouseTable, error) {
	if table.hasColumn(columnPartition) {
		return table, nil
	}
	_, addErr := s.conn.ExecContext(ctx, "ALTER TABLE "+snowflake.Identifier(table.table)+" ADD COLUMN "+partitionColumnSQL)
	now, found, err := s.shape(ctx, table.table)
	switch {
	case err != nil:
		return warehouseTable{}, err
	case !found:
		return warehouseTable{}, fmt.Errorf("the warehouse table %s is gone", table.table)
	case !now.hasColumn(columnPartition):
		return warehouseTable{}, fmt.Errorf("add the column %s to %s: %w", columnPartition, table.table, addErr)
	}
	return now, nil
}

// change makes a plan's changes, one statement each, as Snowflake runs
// one DDL statement a time.
func (s *Session) change(ctx context.Context, name string, plan evolution) error {
	table := snowflake.Identifier(name)
	for _, column := range plan.add {
		if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+table+" ADD COLUMN "+snowflake.Identifier(column.Name)+" "+column.Type+" COMMENT "+quoteLiteral(addedComment)); err != nil {
			return fmt.Errorf("add the column %s to %s: %w", column.Name, name, err)
		}
	}
	for _, column := range plan.widen {
		if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+table+" ALTER COLUMN "+snowflake.Identifier(column.Name)+" SET DATA TYPE "+column.Type); err != nil {
			return fmt.Errorf("widen the column %s of %s to %s: %w", column.Name, name, column.Type, err)
		}
	}
	for _, column := range plan.drop {
		if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+table+" ALTER COLUMN "+snowflake.Identifier(column)+" COMMENT "+quoteLiteral(droppedComment)); err != nil {
			return fmt.Errorf("mark the column %s of %s dropped: %w", column, name, err)
		}
	}
	return nil
}

// addedNote says which columns of a warehouse table its rows may hold null
// in, as the sink added them after it created the table, or nothing.
func addedNote(added []string) string {
	switch len(added) {
	case 0:
		return ""
	case 1:
		return fmt.Sprintf("Rows unchanged since the column %s was added hold null in it: resync the table to fill it.", added[0])
	}
	return fmt.Sprintf("Rows unchanged since the columns %s were added hold null in them: resync the table to fill them.", list(added))
}

// list writes names as "a, b and c".
func list(names []string) string {
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}
