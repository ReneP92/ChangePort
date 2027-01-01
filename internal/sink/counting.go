package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/ReneP92/changeport/internal/rowcount"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// countRows returns how many rows a warehouse table has that are not marked
// deleted, and the position they belong to: one statement reads both, as of
// one moment, and every merge commits them together.
func (s *Session) countRows(ctx context.Context, warehouseTable string) (rows int64, at Position, err error) {
	counts, at, err := s.count(ctx, warehouseTable, []string{"TRUE"}, nil)
	if err != nil {
		return 0, Position{}, err
	}
	return counts[0], at, nil
}

// keyRange is a range of a table's keys, as Postgres writes them: those
// after After, up to To and with it. An empty end is open.
type keyRange struct{ After, To string }

// rangedColumn is a key's column whose ranges Snowflake counts as Postgres
// does.
type rangedColumn struct {
	name, kind string
}

// rangedColumn returns the warehouse table's column of a key of one number,
// UUID or date, or false for another key: texts sort by their collations,
// and a numeric of more digits than a NUMBER holds landed as its text.
func (s *Session) rangedColumn(ctx context.Context, warehouseTable string, key []rowcount.KeyColumn) (rangedColumn, bool, error) {
	if len(key) != 1 {
		return rangedColumn{}, false, nil
	}
	var lands string
	switch key[0].Type {
	case "int2", "int4", "int8", "numeric":
		lands = "NUMBER("
	case "uuid":
		lands = "TEXT"
	case "date":
		lands = "DATE"
	default:
		return rangedColumn{}, false, nil
	}
	table, found, err := s.shape(ctx, warehouseTable)
	if err != nil || !found {
		return rangedColumn{}, false, err
	}
	column := rangedColumn{name: snowflake.WarehouseName(key[0].Name), kind: key[0].Type}
	return column, strings.HasPrefix(table.columns[column.name], lands), nil
}

// bound is the SQL that reads a bound of the column's ranges, and the value
// it binds.
func (c rangedColumn) bound(text string) (sql string, value any) {
	switch c.kind {
	case "uuid":
		return "?", text
	case "date":
		// The dates infinity and -infinity land as.
		switch text {
		case "infinity":
			text = "9999-12-31"
		case "-infinity":
			text = "0001-01-01"
		}
		return "TO_DATE(?, 'YYYY-MM-DD')", text
	}
	_, decimals, _ := strings.Cut(text, ".")
	return fmt.Sprintf("TO_NUMBER(?, 38, %d)", len(decimals)), text
}

// countRanges counts a warehouse table's rows as countRows does, range by
// range of its key's column.
func (s *Session) countRanges(ctx context.Context, warehouseTable string, column rangedColumn, ranges []keyRange) (rows []int64, at Position, err error) {
	name := snowflake.Identifier(column.name)
	var conditions []string
	var args []any
	for _, r := range ranges {
		ends := []string{"TRUE"}
		for _, end := range []struct{ operator, text string }{{">", r.After}, {"<=", r.To}} {
			if end.text == "" {
				continue
			}
			sql, value := column.bound(end.text)
			ends, args = append(ends, name+" "+end.operator+" "+sql), append(args, value)
		}
		conditions = append(conditions, strings.Join(ends, " AND "))
	}
	return s.count(ctx, warehouseTable, conditions, args)
}

// count counts a warehouse table's rows that are not marked deleted, by
// condition, and reads the table's position, in one statement.
func (s *Session) count(ctx context.Context, warehouseTable string, conditions []string, args []any) (rows []int64, at Position, err error) {
	counts := make([]string, len(conditions))
	for i, condition := range conditions {
		// Of no rows at all COUNT_IF is null.
		counts[i] = "COALESCE(COUNT_IF(" + condition + "), 0)"
	}
	result, err := s.conn.QueryContext(ctx, "SELECT C.N, O.TOPIC, O.TOPIC_ID, O.PARTITION, O.NEXT_OFFSET, O.TRUNCATED_AT FROM "+s.offsets+ //nolint:gosec // G202: quoted names and constants
		" O CROSS JOIN (SELECT TO_JSON(ARRAY_CONSTRUCT("+strings.Join(counts, ", ")+")) AS N FROM "+snowflake.Identifier(warehouseTable)+
		" WHERE "+columnDeleted+" IS DISTINCT FROM TRUE) C WHERE O.TABLE_NAME = ? ORDER BY O.PARTITION", append(slices.Clone(args), warehouseTable)...)
	if err != nil {
		return nil, Position{}, fmt.Errorf("count the rows of %s: %w", warehouseTable, err)
	}
	defer func() { _ = result.Close() }()
	var counted string
	for result.Next() {
		var partition int
		var p PartitionPosition
		if err := result.Scan(&counted, &at.Topic, &at.TopicID, &partition, &p.Next, &p.TruncatedAt); err != nil {
			return nil, Position{}, err
		}
		if partition != len(at.Partitions) {
			return nil, Position{}, fmt.Errorf("the offsets table has no row of partition %d of %s", len(at.Partitions), warehouseTable)
		}
		at.Partitions = append(at.Partitions, p)
	}
	if err := result.Err(); err != nil {
		return nil, Position{}, err
	}
	if len(at.Partitions) == 0 {
		return nil, Position{}, fmt.Errorf("the offsets table has no position of %s", warehouseTable)
	}
	if err := json.Unmarshal([]byte(counted), &rows); err != nil {
		return nil, Position{}, fmt.Errorf("read the row counts of %s: %w", warehouseTable, err)
	}
	return rows, at, nil
}

// saveCounted saves a copy of a warehouse table, in place of any saved
// before, while the caller holds the table (Engine.holdTable).
func (s *Session) saveCounted(ctx context.Context, warehouseTable string) error {
	_, err := s.conn.ExecContext(ctx, "CREATE OR REPLACE TRANSIENT TABLE "+snowflake.Identifier(snowflake.CountedTable(warehouseTable))+
		" CLONE "+snowflake.Identifier(warehouseTable)+retentionSQL(0)+
		" COMMENT = "+quoteLiteral("The warehouse table "+warehouseTable+" when Changeport counted its rows and found another number than in Postgres. Changeport drops it 14 days later."))
	if err != nil {
		return fmt.Errorf("save a copy of %s: %w", warehouseTable, err)
	}
	return nil
}

// dropCounted drops a warehouse table's saved copy, if it has one.
func (s *Session) dropCounted(ctx context.Context, warehouseTable string) error {
	return s.dropTable(ctx, snowflake.CountedTable(warehouseTable))
}

// hidesRows returns the name of a policy that has counts of a warehouse
// table's rows be wrong, if there is one: a row access policy, which hides
// rows, or a masking policy on the deleted mark or on one of the columns
// the count reads besides.
func (s *Session) hidesRows(ctx context.Context, warehouseTable string, columns ...string) (name string, err error) {
	policies, err := s.policies(ctx, warehouseTable)
	if err != nil {
		return "", err
	}
	for _, p := range policies {
		if p.kind == "ROW_ACCESS_POLICY" || p.column == columnDeleted || p.column != "" && slices.Contains(columns, p.column) {
			return p.name, nil
		}
	}
	return "", nil
}
