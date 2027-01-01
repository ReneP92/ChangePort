package sink

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	sf "github.com/snowflakedb/gosnowflake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// A resync copies a table anew from the source beside its warehouse table,
// and replaces the warehouse table's rows with the copy once it has caught
// up (docs/snowflake.md, Resyncing a table). Its truth is in the offsets
// table: a table's rows, one per partition of its topic, say which resync it
// last had, and an attempt's copy has rows of its own. What the rows say of
// the resync, all but where it started in each partition, is written alike
// on each.

// copyPrefixOf starts the names of the copies of a warehouse table's
// attempts, _CHANGEPORT_RESYNC_<TableKey>_<attempt>.
func copyPrefixOf(tableKey string) string { return "_CHANGEPORT_RESYNC_" + tableKey + "_" }

// columnUnseen is a copy's column of the columns a row has had no value in,
// as an update that left a large value alone gives none.
const columnUnseen = "_CHANGEPORT_UNSEEN"

// oldRowsTable is the session's temporary table of a warehouse table's rows
// while a replace takes the columns the copy lacks from them.
const oldRowsTable = `"_CHANGEPORT_OLD_ROWS"`

// offsetsRow is the rows of the offsets table of a table or a copy, one per
// partition, as a resync reads them.
type offsetsRow struct {
	Table    string
	Position Position
	// Request is, of a table's rows, the resync it last had; of a copy's,
	// the request its attempt serves.
	Request string
	// ResyncOf is, of a copy's rows, the warehouse table it replaces.
	ResyncOf string
	// ResyncFrom are the offsets the resync started from, by partition, the
	// ends of what the source had committed then; -1 once a start in place
	// is done.
	ResyncFrom []int64
	// Merged says whether a copy merged into its table.
	Merged bool
	// Failed says why the resync failed, if it did.
	Failed string
	// ResyncedAt is when a table's last resync was done.
	ResyncedAt sql.NullTime
}

// attempt is the ID of a copy's attempt.
func (row *offsetsRow) attempt() string { return row.Table[strings.LastIndex(row.Table, "_")+1:] }

// from is the offset the resync started from in the first partition, which
// names a start in place, and is -1 once it is done.
func (row *offsetsRow) from() int64 { return row.ResyncFrom[0] }

// startingInPlace reports whether a table's rows are of a start in place
// that is not done.
func (row *offsetsRow) startingInPlace() bool {
	return row != nil && row.Request == v1alpha1.ResyncStart && row.from() >= 0 && row.Failed == ""
}

// behind reports whether a copy's position is behind a table's in any of
// the table's partitions, which another sink may have moved on.
func (row *offsetsRow) behind(table *offsetsRow) bool {
	for p, at := range table.Position.Partitions {
		if p >= len(row.Position.Partitions) || row.Position.Partitions[p].Next < at.Next {
			return true
		}
	}
	return false
}

// startKey is the attempt name of a table's start in place, which names it to
// the source with the offset it started from.
func startKey(from int64) string { return fmt.Sprintf("start-%d", from) }

// newAttempt returns a new attempt's ID: 8 characters a name takes unquoted.
func newAttempt() string {
	const letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	for i := range b {
		b[i] = letters[int(b[i])%len(letters)]
	}
	return string(b)
}

const offsetsRowColumns = "TABLE_NAME, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, TRUNCATED_AT, REQUEST, RESYNC_OF, RESYNC_FROM, RESYNC_MERGED, RESYNC_FAILED, RESYNCED_AT"

// scanOffsetsRows reads rows of offsetsRowColumns, ordered by table and
// partition, into each table's or copy's, by name.
func scanOffsetsRows(rows *sql.Rows) (map[string]*offsetsRow, error) {
	tables := map[string]*offsetsRow{}
	for rows.Next() {
		var row offsetsRow
		var partition int32
		var at PartitionPosition
		var from int64
		var merged bool
		if err := rows.Scan(&row.Table, &row.Position.Topic, &row.Position.TopicID, &partition, &at.Next, &at.TruncatedAt,
			&row.Request, &row.ResyncOf, &from, &merged, &row.Failed, &row.ResyncedAt); err != nil {
			return nil, err
		}
		table, ok := tables[row.Table]
		if !ok {
			table = &row
			tables[row.Table] = table
		}
		if int(partition) != len(table.Position.Partitions) {
			return nil, fmt.Errorf("the offsets table has no row of partition %d of %s", len(table.Position.Partitions), row.Table)
		}
		table.Position.Partitions = append(table.Position.Partitions, at)
		table.ResyncFrom = append(table.ResyncFrom, from)
		table.Merged = table.Merged || merged
	}
	return tables, rows.Err()
}

// resyncRows returns a warehouse table's rows and its attempt's, if any. A
// table has one attempt at most, as starting one deletes the others' rows.
func (s *Session) resyncRows(ctx context.Context, warehouseTable string) (live, attempt *offsetsRow, err error) {
	rows, err := s.conn.QueryContext(ctx, "SELECT "+offsetsRowColumns+" FROM "+s.offsets+" WHERE TABLE_NAME = ? OR RESYNC_OF = ? ORDER BY TABLE_NAME, PARTITION", warehouseTable, warehouseTable) //nolint:gosec // G202: constant names
	if err != nil {
		return nil, nil, fmt.Errorf("read the resync of %s: %w", warehouseTable, err)
	}
	defer func() { _ = rows.Close() }()
	tables, err := scanOffsetsRows(rows)
	if err != nil {
		return nil, nil, err
	}
	for name, row := range tables {
		switch {
		case name == warehouseTable:
			live = row
		case attempt == nil || row.from() > attempt.from():
			attempt = row
		}
	}
	return live, attempt, nil
}

// insertRowsSQL inserts the rows of a table or a copy, one per partition,
// each of which the statement's VALUES bind as (name, partition, offset),
// with the columns given, unless the condition holds.
func insertRowsSQL(offsets, columns, values string, partitions int, unless string) string {
	rows := strings.TrimSuffix(strings.Repeat("(?, ?, ?), ", partitions), ", ")
	return "INSERT INTO " + offsets + " (TABLE_NAME, PARTITION, NEXT_OFFSET, RESYNC_FROM, TRUNCATED_AT, " + columns + ")" +
		" SELECT COLUMN1, COLUMN2, COLUMN3, COLUMN3, -1, " + values + " FROM VALUES " + rows + " WHERE NOT EXISTS (" + unless + ")"
}

// partitionRows are the bound values of insertRowsSQL's rows: each
// partition at its offset in from.
func partitionRows(name string, from []int64) []any {
	var args []any
	for p, at := range from {
		args = append(args, name, p, at)
	}
	return args
}

// startAttempt starts an attempt of a resync request from the offsets from,
// by partition, unless another sink did, or finished it already, as a sink
// that read the rows before may think: one locked transaction inserts its
// rows only if neither the table's rows nor an attempt of the table holds
// the request, and, if it did, deletes the rows of the table's attempts of
// other requests.
func (s *Session) startAttempt(ctx context.Context, warehouseTable, request, attempt string, topic string, kafka topicState, from []int64) error {
	copyTable := s.copyPrefix + attempt
	insert := insertRowsSQL(s.offsets, "TOPIC, TOPIC_ID, REQUEST, RESYNC_OF", "?, ?, ?, ?", len(kafka.partitions),
		"SELECT 1 FROM "+s.offsets+" WHERE (RESYNC_OF = ? OR TABLE_NAME = ?) AND REQUEST = ?")
	_, err := s.transact(ctx, []statement{
		{insert, append(append([]any{topic, kafka.id, request, warehouseTable}, partitionRows(copyTable, from)...), warehouseTable, warehouseTable, request)},
		{
			"DELETE FROM " + s.offsets + " WHERE RESYNC_OF = ? AND REQUEST <> ? AND EXISTS (SELECT 1 FROM " + s.offsets + " WHERE TABLE_NAME = ?)",
			[]any{warehouseTable, request, copyTable},
		},
	}, -1)
	return err
}

// startInPlace records a table's start in place at the topic's end, unless
// it has rows already.
func (s *Session) startInPlace(ctx context.Context, warehouseTable, topic string, kafka topicState) error {
	insert := insertRowsSQL(s.offsets, "TOPIC, TOPIC_ID, REQUEST", "?, ?, ?", len(kafka.partitions), "SELECT 1 FROM "+s.offsets+" WHERE TABLE_NAME = ?")
	_, err := s.transact(ctx, []statement{{
		insert, append(append([]any{topic, kafka.id, v1alpha1.ResyncStart}, partitionRows(warehouseTable, kafka.ends())...), warehouseTable),
	}}, -1)
	return err
}

// finishInPlace records on each of a table's rows that its start in place,
// from offset from of the first partition, is done.
func (s *Session) finishInPlace(ctx context.Context, warehouseTable string, from int64) error {
	_, err := s.transact(ctx, []statement{{
		"UPDATE " + s.offsets + " SET RESYNC_FROM = -1, RESYNCED_AT = CURRENT_TIMESTAMP() WHERE TABLE_NAME = ? AND REQUEST = ?" +
			" AND EXISTS (SELECT 1 FROM " + s.offsets + " F WHERE F.TABLE_NAME = ? AND F.PARTITION = 0 AND F.RESYNC_FROM = ?)",
		[]any{warehouseTable, v1alpha1.ResyncStart, warehouseTable, from},
	}}, -1)
	return err
}

// failResync records why a resync failed, on its copy's rows or, for a
// start in place, the table's; it is not tried again until the next
// request.
func (s *Session) failResync(ctx context.Context, rowTable, reason string) error {
	_, err := s.transact(ctx, []statement{{
		"UPDATE " + s.offsets + " SET RESYNC_FAILED = ? WHERE TABLE_NAME = ? AND RESYNC_FAILED = ''", []any{reason, rowTable},
	}}, -1)
	return err
}

// dropOrphanCopies drops the table's copies that no attempt's row names, such as
// those of attempts a later request replaced. It lists the copies before it
// reads the rows: a copy is made after its row, so one listed whose row is
// read missing has none.
func (s *Session) dropOrphanCopies(ctx context.Context) error {
	copies, err := s.tableNames(ctx, s.copyPrefix)
	if err != nil || len(copies) == 0 {
		return err
	}
	rows, err := s.conn.QueryContext(ctx, "SELECT TABLE_NAME FROM "+s.offsets+" WHERE RESYNC_OF <> ''") //nolint:gosec // G202: a constant name
	if err != nil {
		return err
	}
	attempts := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			_ = rows.Close()
			return err
		}
		attempts[name] = true
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, name := range copies {
		if attempts[name] {
			continue
		}
		if err := s.dropTable(ctx, name); err != nil {
			return err
		}
	}
	return nil
}

// offsetsKey matches the key that ends an offsets table's name.
var offsetsKey = regexp.MustCompile(`^[0-9A-F]{12}$`)

// forgetUndelivered drops the resyncs of the warehouse tables the
// destination no longer delivers: their copies, and their attempts' rows;
// and the copies saved of them when their row counts differed.
// The offsets tables stay, as a table added back goes on from its position,
// which also tells what its topic's retention dropped meanwhile.
func (s *Session) forgetUndelivered(ctx context.Context, names snowflake.Names, delivered []string) error {
	offsets, err := s.tableNames(ctx, names.OffsetsPrefix)
	if err != nil {
		return err
	}
	for _, name := range offsets {
		key := strings.TrimPrefix(name, names.OffsetsPrefix)
		if !offsetsKey.MatchString(key) || slices.ContainsFunc(delivered, func(table string) bool { return names.OffsetsTable(table) == name }) {
			continue
		}
		s.offsets, s.copyPrefix = snowflake.Identifier(name), copyPrefixOf(key)
		if _, err := s.transact(ctx, []statement{{"DELETE FROM " + s.offsets + " WHERE RESYNC_OF <> ''", nil}}, -1); err != nil {
			return fmt.Errorf("forget the resync of a table no longer delivered: %w", err)
		}
		if err := s.dropOrphanCopies(ctx); err != nil {
			return err
		}
		if err := s.dropTable(ctx, snowflake.CountedPrefix+key); err != nil {
			return err
		}
	}
	return nil
}

func (s *Session) dropTable(ctx context.Context, name string) error {
	if _, err := s.conn.ExecContext(ctx, "DROP TABLE IF EXISTS "+snowflake.Identifier(name)); err != nil {
		return fmt.Errorf("drop the copy %s: %w", name, err)
	}
	return nil
}

// tableNames returns the names of the schema's tables starting with prefix.
func (s *Session) tableNames(ctx context.Context, prefix string) ([]string, error) {
	rows, err := s.conn.QueryContext(ctx, "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_TYPE = 'BASE TABLE' AND STARTSWITH(TABLE_NAME, ?)", prefix)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// resyncFailure is a resync that cannot go on, as its reason says; it fails
// until the next request.
type resyncFailure struct{ reason string }

func (f resyncFailure) Error() string { return f.reason }

// alignColumns makes a warehouse table take its copy's columns, so that the
// copy's rows fit it, each step safe to do again: the table is made if it
// does not exist; columns are added, widened, or dropped and added with
// their new type; its primary key is replaced; and Changeport's comments of
// its columns follow the copy's. Columns the copy lacks stay, as do the
// customer's comments. It returns the columns it makes anew, which are
// empty until the replace, even when it fails. checkPolicies runs first.
func (s *Session) alignColumns(ctx context.Context, warehouseTable string, copied warehouseTable) ([]string, error) {
	live, found, err := s.shape(ctx, warehouseTable)
	if err != nil {
		return nil, err
	}
	name := snowflake.Identifier(warehouseTable)
	if !found {
		if _, err := s.conn.ExecContext(ctx, "CREATE TRANSIENT TABLE IF NOT EXISTS "+name+" LIKE "+snowflake.Identifier(copied.table)+retentionSQL(s.retentionDays)); err != nil {
			return nil, fmt.Errorf("create %s like its copy: %w", warehouseTable, err)
		}
		live, _, err = s.shape(ctx, warehouseTable)
		if err != nil {
			return nil, err
		}
	}
	if live, err = s.withPartitionColumn(ctx, live); err != nil {
		return nil, err
	}
	// The copy's own column, which a sink killed after making the table
	// like the copy may have left.
	if live.hasColumn(columnUnseen) {
		if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+name+" DROP COLUMN IF EXISTS "+columnUnseen); err != nil {
			return nil, err
		}
	}
	retype := retyped(live, copied)
	for _, column := range copied.names {
		have, ok := live.columns[column]
		if column == columnUnseen || !ok || have == copied.columns[column] || slices.Contains(retype, column) {
			continue
		}
		if wider, _ := widened(have, copied.columns[column]); wider {
			if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+name+" ALTER COLUMN "+snowflake.Identifier(column)+" SET DATA TYPE "+copied.columns[column]); err != nil {
				return retype, fmt.Errorf("widen the column %s of %s: %w", column, warehouseTable, err)
			}
		}
	}
	if len(retype) > 0 {
		for _, column := range retype {
			if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+name+" DROP COLUMN "+snowflake.Identifier(column)); err != nil {
				return retype, fmt.Errorf("drop the column %s of %s: %w", column, warehouseTable, err)
			}
			delete(live.columns, column)
		}
	}
	for _, column := range copied.names {
		if _, ok := live.columns[column]; ok || column == columnUnseen {
			continue
		}
		definition := snowflake.Identifier(column) + " " + copied.columns[column]
		if slices.Contains(copied.added, column) {
			definition += " COMMENT " + quoteLiteral(addedComment)
		}
		if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+name+" ADD COLUMN "+definition); err != nil {
			return retype, fmt.Errorf("add the column %s to %s: %w", column, warehouseTable, err)
		}
	}
	for _, column := range copied.names {
		if column == columnUnseen || !live.hasColumn(column) {
			continue
		}
		wantAdded := slices.Contains(copied.added, column)
		haveAdded, haveDropped := slices.Contains(live.added, column), slices.Contains(live.dropped, column)
		var change string
		switch {
		case wantAdded && !haveAdded && (live.own[column] || haveDropped):
			change = " COMMENT " + quoteLiteral(addedComment)
		case !wantAdded && (haveAdded || haveDropped):
			change = " UNSET COMMENT"
		default:
			continue
		}
		if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+name+" ALTER COLUMN "+snowflake.Identifier(column)+change); err != nil {
			return retype, fmt.Errorf("change the comment of the column %s of %s: %w", column, warehouseTable, err)
		}
	}
	if !slices.Equal(sorted(live.key), sorted(copied.key)) {
		key := make([]string, len(copied.key))
		for i, column := range copied.key {
			key[i] = snowflake.Identifier(column)
		}
		if len(live.key) > 0 {
			if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+name+" DROP PRIMARY KEY"); err != nil {
				return retype, fmt.Errorf("drop the primary key of %s: %w", warehouseTable, err)
			}
		}
		if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+name+" ADD PRIMARY KEY ("+strings.Join(key, ", ")+")"); err != nil {
			return retype, fmt.Errorf("give %s its new primary key: %w", warehouseTable, err)
		}
	}
	return retype, nil
}

// hasColumn reports whether the table has a column, as shape read it.
func (t warehouseTable) hasColumn(column string) bool {
	_, ok := t.columns[column]
	return ok
}

// retyped are the columns of a warehouse table whose copy has them of a
// type the table's cannot widen to, which the replace drops and adds again.
func retyped(live, copied warehouseTable) []string {
	var columns []string
	for _, column := range copied.names {
		have, ok := live.columns[column]
		if column == columnUnseen || !ok || have == copied.columns[column] {
			continue
		}
		if _, cannot := widened(have, copied.columns[column]); cannot != "" {
			columns = append(columns, column)
		}
	}
	return columns
}

// policy is a policy set on a warehouse table, or on one of its columns.
type policy struct {
	column, name, kind string
}

// policies returns the policies set on a warehouse table and its columns.
func (s *Session) policies(ctx context.Context, warehouseTable string) ([]policy, error) {
	var database, schema string
	if err := s.conn.QueryRowContext(ctx, "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").Scan(&database, &schema); err != nil {
		return nil, err
	}
	entity := snowflake.Identifier(database) + "." + snowflake.Identifier(schema) + "." + snowflake.Identifier(warehouseTable)
	rows, err := s.conn.QueryContext(ctx, "SELECT COALESCE(REF_COLUMN_NAME, ''), POLICY_NAME, POLICY_KIND FROM TABLE(INFORMATION_SCHEMA.POLICY_REFERENCES(REF_ENTITY_NAME => ?, REF_ENTITY_DOMAIN => 'table'))", entity)
	if err != nil {
		return nil, fmt.Errorf("read the policies of %s: %w", warehouseTable, err)
	}
	defer func() { _ = rows.Close() }()
	var policies []policy
	for rows.Next() {
		var p policy
		if err := rows.Scan(&p.column, &p.name, &p.kind); err != nil {
			return nil, err
		}
		policies = append(policies, p)
	}
	return policies, rows.Err()
}

// checkPolicies fails a resync that a policy on the warehouse table would
// make go wrong, before the table changes: the replace reads the table's
// rows, to keep the values its copy lacks, and deletes them, so a row
// access policy would hide rows from both, a projection policy would fail
// the read, and a masking policy would keep the masked values of the
// columns taken from the old rows: those the copy lacks, those of its rows
// that never had a value in them, and those the resync drops and adds
// again, which keep no value.
func (s *Session) checkPolicies(ctx context.Context, warehouseTable string, copied warehouseTable) error {
	live, found, err := s.shape(ctx, warehouseTable)
	if err != nil || !found {
		return err
	}
	policies, err := s.policies(ctx, warehouseTable)
	if err != nil || len(policies) == 0 {
		return err
	}
	retype := retyped(live, copied)
	unseen := func(column string) (bool, error) {
		var n int64
		err := s.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+snowflake.Identifier(copied.table)+" WHERE ARRAY_CONTAINS(?::VARIANT, "+columnUnseen+")", column).Scan(&n)
		return n > 0, err
	}
	const after = ": unset it, resync the table, and set it again."
	for _, p := range policies {
		switch {
		case p.kind == "ROW_ACCESS_POLICY":
			return resyncFailure{fmt.Sprintf("The row access policy %s is set on the warehouse table, which would hide rows from the resync as it replaces them%s", p.name, after)}
		case p.kind == "PROJECTION_POLICY":
			return resyncFailure{fmt.Sprintf("The projection policy %s is set on the column %s, which the resync reads to keep the values its copy lacks%s", p.name, p.column, after)}
		case p.column == "":
		case slices.Contains(retype, p.column):
			return resyncFailure{fmt.Sprintf("The column %s changed type, so the resync would drop it from the warehouse table and add it again, but the policy %s is set on it%s", p.column, p.name, after)}
		case !copied.hasColumn(p.column):
			return resyncFailure{fmt.Sprintf("The masking policy %s is set on the column %s, whose values the resync keeps, as the source does not have the column, and would keep masked%s", p.name, p.column, after)}
		default:
			if is, err := unseen(p.column); err != nil {
				return err
			} else if is {
				return resyncFailure{fmt.Sprintf("The masking policy %s is set on the column %s, of which the resync keeps values the source left out, and would keep them masked%s", p.name, p.column, after)}
			}
		}
	}
	return nil
}

// replace replaces a warehouse table's rows with its copy's, in one request
// and one transaction, and reports whether it did. After the lock, it
// decides once, into $OK, whether to: the attempt's rows exist and have not
// failed, and none of the table's rows of the copy's topic is ahead of the
// copy's of its partition, which another sink may have moved on meanwhile;
// rows of another topic are not. Every statement after does nothing unless
// $OK: it keeps the table's rows in the session's temporary table, deletes
// them, inserts the copy's, with the columns the copy lacks and those a row
// of it never had a value in taken from the kept rows, replaces the table's
// rows of the offsets table with the copy's, each with TRUNCATED_AT at least
// just before the copy started in its partition, so that a batch from
// before cannot bring back a row the copy left out, and deletes the
// attempt's rows. Readers see the table's old
// rows until it commits, then the copy's; the table itself, with its grants
// and policies, stays. A copy that has no table, having merged nothing,
// replaces the rows with none.
func (s *Session) replace(ctx context.Context, warehouseTable string, attempt *offsetsRow, copied *warehouseTable) (bool, error) {
	live, liveFound, err := s.shape(ctx, warehouseTable)
	if err != nil {
		return false, err
	}
	name := snowflake.Identifier(warehouseTable)
	// Snowflake sets a variable from one subquery, and evaluates no
	// correlated one there.
	ok := "(SELECT COUNT(*) > 0 FROM " + s.offsets + " WHERE TABLE_NAME = ? AND PARTITION = 0 AND RESYNC_FAILED = '' AND " +
		"NOT EXISTS (SELECT 1 FROM " + s.offsets + " L LEFT JOIN " + s.offsets + " C ON C.TABLE_NAME = ? AND C.PARTITION = L.PARTITION" +
		" WHERE L.TABLE_NAME = ? AND L.TOPIC_ID = (SELECT TOPIC_ID FROM " + s.offsets + " WHERE TABLE_NAME = ? AND PARTITION = 0)" +
		" AND (C.NEXT_OFFSET IS NULL OR C.NEXT_OFFSET < L.NEXT_OFFSET)))"
	statements := []statement{{"SET OK = " + ok, []any{attempt.Table, attempt.Table, warehouseTable, attempt.Table}}}
	if liveFound {
		if _, err := s.conn.ExecContext(ctx, "CREATE OR REPLACE TEMPORARY TABLE "+oldRowsTable+" LIKE "+name+retentionSQL(0)); err != nil {
			return false, fmt.Errorf("make the table for %s's rows: %w", warehouseTable, err)
		}
		statements = append(statements,
			statement{"INSERT INTO " + oldRowsTable + " SELECT * FROM " + name + " WHERE $OK", nil},
			statement{"DELETE FROM " + name + " WHERE $OK", nil})
		if copied != nil {
			statements = append(statements, statement{insertCopySQL(name, live, *copied), nil})
		}
	}
	statements = append(statements,
		statement{"DELETE FROM " + s.offsets + " WHERE TABLE_NAME = ? AND $OK", []any{warehouseTable}},
		statement{
			"INSERT INTO " + s.offsets + " (TABLE_NAME, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, TRUNCATED_AT, REQUEST, RESYNCED_AT)" +
				" SELECT ?, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, GREATEST(TRUNCATED_AT, RESYNC_FROM - 1), REQUEST, CURRENT_TIMESTAMP()" +
				" FROM " + s.offsets + " WHERE TABLE_NAME = ? AND $OK",
			[]any{warehouseTable, attempt.Table},
		},
		statement{"DELETE FROM " + s.offsets + " WHERE TABLE_NAME = ? AND $OK", []any{attempt.Table}},
		statement{"SELECT $OK", nil})
	replaced, err := s.transact(ctx, statements, len(statements)-1)
	return replaced, err
}

// insertCopySQL inserts a copy's rows into a warehouse table, which took the
// copy's columns before shape read it, joined by key with the table's kept rows: a column of the
// table's that the copy lacks, dropped from the source or the customer's,
// keeps the kept row's value, and so does one the copy's row never had a
// value in.
func insertCopySQL(name string, live, copied warehouseTable) string {
	var columns, values, on []string
	for _, column := range live.names {
		id := snowflake.Identifier(column)
		columns = append(columns, id)
		switch {
		case !copied.hasColumn(column):
			values = append(values, "O."+id)
		case slices.Contains(copied.key, column) || strings.HasPrefix(column, metadataPrefix):
			values = append(values, "C."+id)
		default:
			values = append(values, fmt.Sprintf("IFF(ARRAY_CONTAINS(%s::VARIANT, C.%s), O.%s, C.%s)", quoteLiteral(column), columnUnseen, id, id))
		}
	}
	for _, column := range copied.key {
		id := snowflake.Identifier(column)
		on = append(on, "O."+id+" = C."+id)
	}
	return "INSERT INTO " + name + " (" + strings.Join(columns, ", ") + ") SELECT " + strings.Join(values, ", ") +
		" FROM " + snowflake.Identifier(copied.table) + " C LEFT JOIN " + oldRowsTable + " O ON " + strings.Join(on, " AND ") + " WHERE $OK"
}

// statement is one statement of a request, with its arguments.
type statement struct {
	sql  string
	args []any
}

// transact runs statements in one request and one transaction, after the
// lock, and returns the boolean the statement at index returned, if index
// is one; a statement that fails rolls the transaction back.
func (s *Session) transact(ctx context.Context, statements []statement, index int) (bool, error) {
	all := append([]statement{{"BEGIN", nil}, {lockSQL(s.offsets), nil}}, statements...)
	all = append(all, statement{"COMMIT", nil})
	var request []string
	var args []any
	for _, st := range all {
		request = append(request, st.sql)
		args = append(args, st.args...)
	}
	multi, err := sf.WithMultiStatement(ctx, len(all))
	if err != nil {
		return false, err
	}
	if index >= 0 {
		// After BEGIN and the lock.
		index += 2
	}
	defer s.waitUntilFree()()
	result, err := s.returned(multi, strings.Join(request, "; ")+";", args, index)
	if err != nil {
		if _, rollback := s.conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK"); rollback != nil {
			return false, errors.Join(err, fmt.Errorf("roll back: %w", rollback))
		}
		return false, err
	}
	return result, nil
}

// returned runs a request of several statements and returns the boolean the
// one at index returned, if any.
func (s *Session) returned(ctx context.Context, request string, args []any, index int) (bool, error) {
	rows, err := s.conn.QueryContext(ctx, request, args...)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	var result bool
	for i := 0; ; i++ {
		for rows.Next() {
			if i == index {
				var value sql.NullBool
				if err := rows.Scan(&value); err != nil {
					return false, err
				}
				result = value.Bool
			}
		}
		if err := rows.Err(); err != nil {
			return false, err
		}
		if !rows.NextResultSet() {
			break
		}
	}
	return result, rows.Err()
}

// resyncStatus is a table's resync as its rows say, for its status, with
// what the source's scan says while it copies, or where its copy waits, or
// nil without one.
func resyncStatus(live, attempt *offsetsRow, scan Scan, destination string, stopped *copyStop) *v1alpha1.TableResync {
	switch {
	case attempt != nil && attempt.Failed != "":
		return &v1alpha1.TableResync{RequestedAt: attempt.Request, Attempt: attempt.attempt(), State: v1alpha1.ResyncFailed, Message: attempt.Failed}
	case attempt != nil && stopped != nil:
		return &v1alpha1.TableResync{
			RequestedAt: attempt.Request, Attempt: attempt.attempt(), State: v1alpha1.ResyncCopying,
			Message: stopped.reason, StoppedAt: stopped.at,
		}
	case attempt != nil:
		return &v1alpha1.TableResync{
			RequestedAt: attempt.Request, Attempt: attempt.attempt(), State: v1alpha1.ResyncCopying,
			Message: scan.waiting(destination + "/" + attempt.attempt()),
		}
	case live != nil && live.Request == v1alpha1.ResyncStart && live.Failed != "":
		return &v1alpha1.TableResync{RequestedAt: live.Request, Attempt: startKey(live.from()), State: v1alpha1.ResyncFailed, Message: live.Failed}
	case live.startingInPlace():
		return &v1alpha1.TableResync{
			RequestedAt: live.Request, Attempt: startKey(live.from()), State: v1alpha1.ResyncCopying,
			Message: scan.waiting(destination + "/" + startKey(live.from())),
		}
	case live != nil && live.Request != "" && live.ResyncedAt.Valid:
		at := metav1.NewTime(live.ResyncedAt.Time.UTC().Truncate(time.Second))
		return &v1alpha1.TableResync{RequestedAt: live.Request, State: v1alpha1.ResyncDone, FinishedAt: &at}
	}
	return nil
}

// Scan is the source's snapshot of a table, as the source's status has it:
// the resyncs it copies the table again for.
type Scan struct {
	// State is the snapshot's: Pending, Running, Verifying, Done or Failed.
	State string
	// Resyncs are the keys of the resyncs it serves.
	Resyncs []string
	// Message says why it waits or failed.
	Message string
	// Topic says the table is a custom source's topic, which no source
	// copies again: every resync's copy reads the topic itself, so it is
	// done once it caught up.
	Topic bool
}

// serves reports whether the scan serves a resync's key.
func (s Scan) serves(key string) bool { return s.Topic || slices.Contains(s.Resyncs, key) }

// done reports whether the scan for a resync's key is done.
func (s Scan) done(key string) bool {
	return s.Topic || s.serves(key) && s.State == v1alpha1.SnapshotDone
}

// failed returns why the scan for a resync's key failed, if it did.
func (s Scan) failed(key string) string {
	if s.serves(key) && s.State == v1alpha1.SnapshotFailed {
		return "The source could not copy the table again: " + strings.TrimSuffix(s.Message, ".") + "."
	}
	return ""
}

// waiting says what a resync waits for of the source, if anything.
func (s Scan) waiting(key string) string {
	switch {
	case s.Topic:
		return "The copy reads the topic from where it joined the source, then replaces the warehouse table's rows."
	case !s.serves(key):
		return "Waiting for the source to copy the table again."
	case s.State == v1alpha1.SnapshotPending && s.Message != "":
		return "The source waits to copy the table again: " + s.Message
	case s.State == v1alpha1.SnapshotVerifying:
		return s.Message
	case s.State == v1alpha1.SnapshotDone:
		return "The source copied the table; the copy catches up, then replaces the warehouse table's rows."
	}
	return ""
}
