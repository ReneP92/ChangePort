package sink

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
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
// table: a table's row says which resync it last had, and an attempt's copy
// has a row of its own.

// copyPrefix starts the name of an attempt's copy, _CHANGEPORT_RESYNC_<ID>.
const copyPrefix = "_CHANGEPORT_RESYNC_"

// columnUnseen is a copy's column of the columns a row has had no value in,
// as an update that left a large value alone gives none.
const columnUnseen = "_CHANGEPORT_UNSEEN"

// oldRowsTable is the session's temporary table of a warehouse table's rows
// while a replace takes the columns the copy lacks from them.
const oldRowsTable = `"_CHANGEPORT_OLD_ROWS"`

// offsetsRow is a row of the offsets table, as a resync reads it.
type offsetsRow struct {
	Table    string
	Position Position
	// Request is, of a table's row, the resync it last had; of a copy's,
	// the request its attempt serves.
	Request string
	// ResyncOf is, of a copy's row, the warehouse table it replaces.
	ResyncOf string
	// ResyncFrom is the offset the resync started from, the end of what
	// the source had committed then; -1 once a start in place is done.
	ResyncFrom int64
	// Merged says whether a copy merged into its table.
	Merged bool
	// Failed says why the resync failed, if it did.
	Failed string
	// ResyncedAt is when a table's last resync was done.
	ResyncedAt sql.NullTime
}

// attempt is the ID of a copy's attempt.
func (row *offsetsRow) attempt() string { return strings.TrimPrefix(row.Table, copyPrefix) }

// startingInPlace reports whether a table's row is of a start in place that
// is not done.
func (row *offsetsRow) startingInPlace() bool {
	return row != nil && row.Request == v1alpha1.ResyncStart && row.ResyncFrom >= 0 && row.Failed == ""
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

func scanOffsetsRow(rows *sql.Rows) (offsetsRow, error) {
	var row offsetsRow
	err := rows.Scan(&row.Table, &row.Position.Topic, &row.Position.TopicID, &row.Position.Partition, &row.Position.Next, &row.Position.TruncatedAt,
		&row.Request, &row.ResyncOf, &row.ResyncFrom, &row.Merged, &row.Failed, &row.ResyncedAt)
	return row, err
}

// resyncRows returns a warehouse table's row and its attempt's, if any. A
// table has one attempt at most, as starting one deletes the others' rows.
func (s *Session) resyncRows(ctx context.Context, warehouseTable string) (live, attempt *offsetsRow, err error) {
	rows, err := s.conn.QueryContext(ctx, "SELECT "+offsetsRowColumns+" FROM "+s.offsets+" WHERE TABLE_NAME = ? OR RESYNC_OF = ?", warehouseTable, warehouseTable) //nolint:gosec // G202: constant names
	if err != nil {
		return nil, nil, fmt.Errorf("read the resync of %s: %w", warehouseTable, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		row, err := scanOffsetsRow(rows)
		if err != nil {
			return nil, nil, err
		}
		switch {
		case row.Table == warehouseTable:
			live = &row
		case attempt == nil || row.ResyncFrom > attempt.ResyncFrom:
			attempt = &row
		}
	}
	return live, attempt, rows.Err()
}

// startAttempt starts an attempt of a resync request from the topic's end,
// unless another sink did, or finished it already, as a sink that read the
// rows before may think: one locked transaction inserts its row only if
// neither the table's row nor an attempt of the table holds the request,
// and, if it did, deletes the rows of the table's attempts of other
// requests.
func (s *Session) startAttempt(ctx context.Context, warehouseTable, request, attempt string, topic string, kafka topicState) error {
	copyTable := copyPrefix + attempt
	_, err := s.transact(ctx, []statement{
		{
			"INSERT INTO " + s.offsets + " (TABLE_NAME, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, TRUNCATED_AT, REQUEST, RESYNC_OF, RESYNC_FROM)" +
				" SELECT ?, ?, ?, 0, ?, -1, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM " + s.offsets + " WHERE (RESYNC_OF = ? OR TABLE_NAME = ?) AND REQUEST = ?)",
			[]any{copyTable, topic, kafka.id, kafka.end, request, warehouseTable, kafka.end, warehouseTable, warehouseTable, request},
		},
		{
			"DELETE FROM " + s.offsets + " WHERE RESYNC_OF = ? AND REQUEST <> ? AND EXISTS (SELECT 1 FROM " + s.offsets + " WHERE TABLE_NAME = ?)",
			[]any{warehouseTable, request, copyTable},
		},
	}, -1)
	return err
}

// startInPlace records a table's start in place at the topic's end, unless
// it has a row already.
func (s *Session) startInPlace(ctx context.Context, warehouseTable, topic string, kafka topicState) error {
	_, err := s.transact(ctx, []statement{{
		"INSERT INTO " + s.offsets + " (TABLE_NAME, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, TRUNCATED_AT, REQUEST, RESYNC_FROM)" +
			" SELECT ?, ?, ?, 0, ?, -1, ?, ? WHERE NOT EXISTS (SELECT 1 FROM " + s.offsets + " WHERE TABLE_NAME = ?)",
		[]any{warehouseTable, topic, kafka.id, kafka.end, v1alpha1.ResyncStart, kafka.end, warehouseTable},
	}}, -1)
	return err
}

// finishInPlace records that a table's start in place is done.
func (s *Session) finishInPlace(ctx context.Context, warehouseTable string, from int64) error {
	_, err := s.transact(ctx, []statement{{
		"UPDATE " + s.offsets + " SET RESYNC_FROM = -1, RESYNCED_AT = CURRENT_TIMESTAMP() WHERE TABLE_NAME = ? AND REQUEST = ? AND RESYNC_FROM = ?",
		[]any{warehouseTable, v1alpha1.ResyncStart, from},
	}}, -1)
	return err
}

// failResync records why a resync failed, on its copy's row or, for a start
// in place, the table's; it is not tried again until the next request.
func (s *Session) failResync(ctx context.Context, rowTable, reason string) error {
	_, err := s.transact(ctx, []statement{{
		"UPDATE " + s.offsets + " SET RESYNC_FAILED = ? WHERE TABLE_NAME = ? AND RESYNC_FAILED = ''", []any{reason, rowTable},
	}}, -1)
	return err
}

// dropOrphanCopies drops the copies that no attempt's row names, such as
// those of attempts a later request replaced. It lists the copies before it
// reads the rows: a copy is made after its row, so one listed whose row is
// read missing has none.
func (s *Session) dropOrphanCopies(ctx context.Context) error {
	copies, err := s.tableNames(ctx, copyPrefix)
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
		if _, err := s.conn.ExecContext(ctx, "DROP TABLE IF EXISTS "+snowflake.Identifier(name)); err != nil {
			return fmt.Errorf("drop the copy %s: %w", name, err)
		}
	}
	return nil
}

// forgetAttempts deletes the rows of the attempts of warehouse tables the
// destination no longer delivers, whose copies dropOrphanCopies then drops,
// and reports whether there were any.
func (s *Session) forgetAttempts(ctx context.Context, delivered []string) (bool, error) {
	rows, err := s.conn.QueryContext(ctx, "SELECT DISTINCT RESYNC_OF FROM "+s.offsets+" WHERE RESYNC_OF <> ''") //nolint:gosec // G202: a constant name
	if err != nil {
		return false, err
	}
	var gone []any
	for rows.Next() {
		var of string
		if err := rows.Scan(&of); err != nil {
			_ = rows.Close()
			return false, err
		}
		if !slices.Contains(delivered, of) {
			gone = append(gone, of)
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil || len(gone) == 0 {
		return false, err
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?, ", len(gone)), ", ")
	_, err = s.transact(ctx, []statement{{"DELETE FROM " + s.offsets + " WHERE RESYNC_OF IN (" + placeholders + ")", gone}}, -1)
	return true, err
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
		if _, err := s.conn.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+name+" LIKE "+snowflake.Identifier(copied.table)); err != nil {
			return nil, fmt.Errorf("create %s like its copy: %w", warehouseTable, err)
		}
		live, _, err = s.shape(ctx, warehouseTable)
		if err != nil {
			return nil, err
		}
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
// decides once, into $OK, whether to: the attempt's row exists and has not
// failed, and the table has no row, or its row is of another topic, or the
// copy's position is not behind the table's, which another sink may have
// moved on meanwhile. Every statement after does nothing unless $OK: it keeps
// the table's rows in the session's temporary table, deletes them, inserts
// the copy's, with the columns the copy lacks and those a row of it never
// had a value in taken from the kept rows, sets the table's row to the
// copy's position and topic, with TRUNCATED_AT at least just before the
// copy started, so that a batch from before cannot bring back a row the
// copy left out, and deletes the attempt's row. Readers see the table's old
// rows until it commits, then the copy's; the table itself, with its grants
// and policies, stays. A copy that has no table, having merged nothing,
// replaces the rows with none.
func (s *Session) replace(ctx context.Context, warehouseTable string, attempt *offsetsRow, copied *warehouseTable) (bool, error) {
	live, liveFound, err := s.shape(ctx, warehouseTable)
	if err != nil {
		return false, err
	}
	name := snowflake.Identifier(warehouseTable)
	ok := "(SELECT COUNT(*) > 0 FROM " + s.offsets + " A WHERE A.TABLE_NAME = ? AND A.RESYNC_FAILED = '' AND (" +
		"NOT EXISTS (SELECT 1 FROM " + s.offsets + " L WHERE L.TABLE_NAME = ?) OR " +
		"EXISTS (SELECT 1 FROM " + s.offsets + " L WHERE L.TABLE_NAME = ? AND (L.TOPIC_ID <> A.TOPIC_ID OR A.NEXT_OFFSET >= L.NEXT_OFFSET))))"
	statements := []statement{{"SET OK = " + ok, []any{attempt.Table, warehouseTable, warehouseTable}}}
	if liveFound {
		if _, err := s.conn.ExecContext(ctx, "CREATE OR REPLACE TEMPORARY TABLE "+oldRowsTable+" LIKE "+name); err != nil {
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
		statement{
			"MERGE INTO " + s.offsets + " T USING (SELECT ? AS TABLE_NAME, A.TOPIC, A.TOPIC_ID, A.PARTITION, A.NEXT_OFFSET, GREATEST(A.TRUNCATED_AT, A.RESYNC_FROM - 1) AS TRUNCATED_AT, A.REQUEST" +
				" FROM " + s.offsets + " A WHERE A.TABLE_NAME = ? AND $OK) S ON T.TABLE_NAME = S.TABLE_NAME AND T.PARTITION = S.PARTITION" +
				" WHEN MATCHED THEN UPDATE SET TOPIC = S.TOPIC, TOPIC_ID = S.TOPIC_ID, NEXT_OFFSET = S.NEXT_OFFSET, TRUNCATED_AT = S.TRUNCATED_AT," +
				" REQUEST = S.REQUEST, RESYNC_FROM = -1, RESYNC_FAILED = '', RESYNCED_AT = CURRENT_TIMESTAMP()" +
				" WHEN NOT MATCHED THEN INSERT (TABLE_NAME, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, TRUNCATED_AT, REQUEST, RESYNCED_AT)" +
				" VALUES (S.TABLE_NAME, S.TOPIC, S.TOPIC_ID, S.PARTITION, S.NEXT_OFFSET, S.TRUNCATED_AT, S.REQUEST, CURRENT_TIMESTAMP())",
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
// what the source's scan says while it copies, or nil without one.
func resyncStatus(live, attempt *offsetsRow, scan Scan, destination string) *v1alpha1.TableResync {
	switch {
	case attempt != nil && attempt.Failed != "":
		return &v1alpha1.TableResync{RequestedAt: attempt.Request, Attempt: attempt.attempt(), State: v1alpha1.ResyncFailed, Message: attempt.Failed}
	case attempt != nil:
		return &v1alpha1.TableResync{
			RequestedAt: attempt.Request, Attempt: attempt.attempt(), State: v1alpha1.ResyncCopying,
			Message: scan.waiting(destination + "/" + attempt.attempt()),
		}
	case live != nil && live.Request == v1alpha1.ResyncStart && live.Failed != "":
		return &v1alpha1.TableResync{RequestedAt: live.Request, Attempt: startKey(live.ResyncFrom), State: v1alpha1.ResyncFailed, Message: live.Failed}
	case live.startingInPlace():
		return &v1alpha1.TableResync{
			RequestedAt: live.Request, Attempt: startKey(live.ResyncFrom), State: v1alpha1.ResyncCopying,
			Message: scan.waiting(destination + "/" + startKey(live.ResyncFrom)),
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
	// State is the snapshot's: Pending, Running, Done or Failed.
	State string
	// Resyncs are the keys of the resyncs it serves.
	Resyncs []string
	// Message says why it waits or failed.
	Message string
}

// serves reports whether the scan serves a resync's key.
func (s Scan) serves(key string) bool { return slices.Contains(s.Resyncs, key) }

// done reports whether the scan for a resync's key is done.
func (s Scan) done(key string) bool { return s.serves(key) && s.State == v1alpha1.SnapshotDone }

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
	case !s.serves(key):
		return "Waiting for the source to copy the table again."
	case s.State == v1alpha1.SnapshotPending && s.Message != "":
		return "The source waits to copy the table again: " + s.Message
	case s.State == v1alpha1.SnapshotDone:
		return "The source copied the table; the copy catches up, then replaces the warehouse table's rows."
	}
	return ""
}
