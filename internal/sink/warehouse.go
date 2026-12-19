package sink

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	sf "github.com/snowflakedb/gosnowflake"

	"github.com/ReneP92/changeport/internal/snowflake"
)

// The columns Changeport adds to every warehouse table (docs/snowflake.md).
const (
	columnDeleted   = "_CHANGEPORT_DELETED"
	columnOffset    = "_CHANGEPORT_OFFSET"
	columnChangedAt = "_CHANGEPORT_CHANGED_AT"
	columnSyncedAt  = "_CHANGEPORT_SYNCED_AT"
)

// batchTable and batchStage are a session's own: the temporary table a
// batch loads into and the stage its file is put on, when it has one.
const (
	batchTable = `"_CHANGEPORT_BATCH"`
	batchStage = `"_CHANGEPORT_BATCH"`
)

// timestampLayout is how the batch table holds when a change committed,
// which timestampFormat reads.
const (
	timestampLayout = "2006-01-02 15:04:05.000000 -07:00"
	timestampFormat = "YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM"
)

// defaultArrayThreshold is gosnowflake's CLIENT_STAGE_ARRAY_BINDING_THRESHOLD
// by default: from it on, bound arrays go through a stage of the driver's.
// The account sends the driver its own at sign-in, which the driver keeps to
// itself; were it lower, the driver's stage would take the arrays, which
// lands them alike, if slower than the sink's file.
const defaultArrayThreshold = 65280

// Position is where a table's merges have got to in its topic: the next
// offset to merge, and the offset of the table's latest truncate, before
// which no change lands.
type Position struct {
	Topic       string
	TopicID     string
	Partition   int32
	Next        int64
	TruncatedAt int64
}

// Session is the sink's session in a destination's account, in which it
// loads and merges batches: the batch table and stage are the session's
// own, and go with it.
type Session struct {
	conn *sql.Conn
	// offsets is the offsets table's quoted name, offsetsName its own.
	offsets, offsetsName string
	// arrayThreshold is how many values a batch binds as arrays at most;
	// a larger batch is put on the stage as a file.
	arrayThreshold int
}

// OpenSession opens a session as the destination's user, whose database and
// schema are the account's.
func OpenSession(ctx context.Context, db *sql.DB, names snowflake.Names) (*Session, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	s := &Session{conn: conn, offsets: snowflake.Identifier(names.Offsets), offsetsName: names.Offsets, arrayThreshold: defaultArrayThreshold}
	return s, nil
}

// Close ends the session.
func (s *Session) Close() error { return s.conn.Close() }

// AbortOthers aborts the open transactions of the user's other sessions,
// which a killed sink can leave behind holding locks that would stall every
// MERGE of their tables (docs/snowflake.md, Exactly once). The checks, the
// only other sessions of the user, open no transactions.
func (s *Session) AbortOthers(ctx context.Context) error {
	var current string
	if err := s.conn.QueryRowContext(ctx, "SELECT CURRENT_SESSION()").Scan(&current); err != nil {
		return err
	}
	rows, err := s.conn.QueryContext(ctx, "SHOW TRANSACTIONS")
	if err != nil {
		return err
	}
	columns, err := rows.Columns()
	if err != nil {
		_ = rows.Close()
		return err
	}
	var others []string
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			_ = rows.Close()
			return err
		}
		row := map[string]string{}
		for i, column := range columns {
			row[strings.ToLower(column)] = values[i].String
		}
		if row["session"] != current {
			others = append(others, row["id"])
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, id := range others {
		if _, err := s.conn.ExecContext(ctx, "SELECT SYSTEM$ABORT_TRANSACTION(?)", id); err != nil {
			return fmt.Errorf("abort the transaction %s: %w", id, err)
		}
	}
	return nil
}

// CreateOffsets creates the destination's offsets table, if there is none,
// with its lock row.
func (s *Session) CreateOffsets(ctx context.Context) error {
	if _, err := s.conn.ExecContext(ctx, snowflake.CreateOffsetsSQL(s.offsets)); err != nil {
		return err
	}
	// The checks made the tables of earlier destinations without the
	// columns added since. Snowflake refuses ADD COLUMN IF NOT EXISTS of a
	// column the table has, so the sink looks first; two sinks adding one
	// at once, the second fails, and its catch-up is tried again.
	rows, err := s.conn.QueryContext(ctx, `SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS
  WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = ?`, s.offsetsName)
	if err != nil {
		return err
	}
	has := map[string]bool{}
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			_ = rows.Close()
			return err
		}
		has[column] = true
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, c := range snowflake.OffsetsColumns {
		if has[c.Name] {
			continue
		}
		if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+s.offsets+" ADD COLUMN "+c.Name+" "+c.Definition); err != nil {
			return fmt.Errorf("add the column %s to the offsets table: %w", c.Name, err)
		}
	}
	// Two sinks starting at once may both add it, which does no harm: the
	// lock updates every lock row.
	_, err = s.conn.ExecContext(ctx, lockRowSQL(s.offsets))
	return err
}

// lockRowSQL adds the offsets table's lock row, if it has none.
func lockRowSQL(offsets string) string {
	return "INSERT INTO " + offsets + ` (TABLE_NAME, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET)
  SELECT '', '', '', -1, 0 WHERE NOT EXISTS (SELECT 1 FROM ` + offsets + " WHERE TABLE_NAME = '')"
}

// lockSQL updates the offsets table's lock row, which every transaction of
// the destination's does first. Snowflake enforces no primary key, and a
// MERGE reads its table as the statement began, though it may then wait
// for another's lock: two sinks merging one batch at once would both insert
// its rows. An UPDATE of a row locks the whole table until the transaction
// ends, so the second sink's transaction waits here, and its MERGE begins
// once the first's has committed, and finds its rows. An INSERT takes no
// such lock, so the row is there before any transaction.
func lockSQL(offsets string) string {
	return "UPDATE " + offsets + " SET NEXT_OFFSET = NEXT_OFFSET WHERE TABLE_NAME = ''"
}

// Position returns where a warehouse table's merges have got to, or false
// if none has merged yet.
func (s *Session) Position(ctx context.Context, warehouseTable string) (Position, bool, error) {
	if warehouseTable == "" {
		return Position{}, false, errors.New("a warehouse table has a name")
	}
	var p Position
	err := s.conn.QueryRowContext(ctx, "SELECT TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, TRUNCATED_AT FROM "+s.offsets+" WHERE TABLE_NAME = ?",
		warehouseTable).Scan(&p.Topic, &p.TopicID, &p.Partition, &p.Next, &p.TruncatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Position{}, false, nil
	}
	return p, err == nil, err
}

// CreateTable creates a warehouse table for a table's columns, with the
// columns Changeport adds, if there is none, and a resync's copy with the
// column of those its rows never had a value in. Every column is nullable
// but the key's, whatever Postgres's constraints, as a deleted row keeps
// only its key's values when it was never seen.
func (s *Session) CreateTable(ctx context.Context, warehouseTable string, table *Table, copy bool) error {
	var columns, key []string
	for i, column := range table.Columns {
		definition := snowflake.Identifier(column.Name) + " " + column.Type
		if isKey(table, i) {
			definition += " NOT NULL"
		}
		columns = append(columns, definition)
	}
	for _, i := range table.Key {
		key = append(key, snowflake.Identifier(table.Columns[i].Name))
	}
	columns = append(columns,
		columnDeleted+" BOOLEAN NOT NULL", columnOffset+" NUMBER(38,0) NOT NULL",
		columnChangedAt+" TIMESTAMP_TZ(6)", columnSyncedAt+" TIMESTAMP_TZ(6) NOT NULL")
	if copy {
		columns = append(columns, columnUnseen+" ARRAY")
	}
	columns = append(columns, "PRIMARY KEY ("+strings.Join(key, ", ")+")")
	_, err := s.conn.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+snowflake.Identifier(warehouseTable)+" (\n  "+strings.Join(columns, ",\n  ")+")")
	return err
}

// Load puts a folded batch into the session's batch table, which it makes
// anew: a text column for each of the table's columns, with a mask of their
// nulls, as bound arrays of text cannot hold nulls, and the rows' offsets,
// deletes, commit times and unchanged columns. A batch of more values than
// gosnowflake binds as arrays itself goes as a file, put on the session's
// stage and copied, which CHA-89's spike found faster.
func (s *Session) Load(ctx context.Context, table *Table, rows []Row) error {
	var columns []string
	for i := range table.Columns {
		columns = append(columns, batchColumn(i)+" TEXT")
	}
	columns = append(columns, "_NULLS TEXT", "_UNCHANGED TEXT", "_OFFSET TEXT", "_DELETED TEXT", "_CHANGED_AT TEXT")
	if _, err := s.conn.ExecContext(ctx, "CREATE OR REPLACE TEMPORARY TABLE "+batchTable+" ("+strings.Join(columns, ", ")+")"); err != nil {
		return fmt.Errorf("create the batch table: %w", err)
	}
	values, err := batchValues(table, rows)
	if err != nil {
		return err
	}
	// gosnowflake binds through its own stage from the threshold on.
	if len(rows)*len(values) < s.arrayThreshold {
		args := make([]any, len(values))
		for i := range values {
			args[i] = sf.Array(&values[i])
		}
		placeholders := strings.TrimSuffix(strings.Repeat("?, ", len(values)), ", ")
		insert := "INSERT INTO " + batchTable + " VALUES (" + placeholders + ")" //nolint:gosec // G202: a constant name and placeholders
		if _, err := s.conn.ExecContext(ctx, insert, args...); err != nil {
			return fmt.Errorf("load the batch: %w", err)
		}
		return nil
	}
	return s.loadFile(ctx, values, len(rows))
}

// loadFile puts the batch's values on the session's stage as a CSV file and
// copies it into the batch table. No field is read as null, not even an
// empty one or \N, as the null mask says which are.
func (s *Session) loadFile(ctx context.Context, values [][]string, n int) error {
	var file bytes.Buffer
	w := csv.NewWriter(&file)
	record := make([]string, len(values))
	for row := range n {
		for i := range values {
			record[i] = values[i][row]
		}
		if err := w.Write(record); err != nil {
			return err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return err
	}
	if _, err := s.conn.ExecContext(ctx, "CREATE TEMPORARY STAGE IF NOT EXISTS "+batchStage); err != nil {
		return fmt.Errorf("create the batch stage: %w", err)
	}
	put := sf.WithFileStream(ctx, &file)
	if _, err := s.conn.ExecContext(put, "PUT 'file:///batch.csv' @"+batchStage+" AUTO_COMPRESS = TRUE OVERWRITE = TRUE"); err != nil {
		return fmt.Errorf("put the batch on the stage: %w", err)
	}
	if _, err := s.conn.ExecContext(ctx, "COPY INTO "+batchTable+" FROM @"+batchStage+`/batch.csv.gz
		FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' EMPTY_FIELD_AS_NULL = FALSE NULL_IF = () ESCAPE_UNENCLOSED_FIELD = NONE) PURGE = TRUE`); err != nil {
		return fmt.Errorf("copy the batch: %w", err)
	}
	return nil
}

// batchColumn is the batch table's column of a table's column.
func batchColumn(i int) string { return `"C` + strconv.Itoa(i) + `"` }

// batchValues are the batch table's columns' values, column by column.
func batchValues(table *Table, rows []Row) ([][]string, error) {
	n := len(table.Columns)
	values := make([][]string, n+5)
	for i := range values {
		values[i] = make([]string, len(rows))
	}
	nulls := make([]byte, n)
	for r, row := range rows {
		for i, text := range row.Texts {
			nulls[i] = '0'
			if text == nil {
				nulls[i] = '1'
				continue
			}
			values[i][r] = *text
		}
		unchanged, err := json.Marshal(append([]string{}, row.Unchanged...))
		if err != nil {
			return nil, err
		}
		values[n][r] = string(nulls)
		values[n+1][r] = string(unchanged)
		values[n+2][r] = strconv.FormatInt(row.Offset, 10)
		values[n+3][r] = strconv.FormatBool(row.Deleted)
		values[n+4][r] = row.CommittedAt.UTC().Format(timestampLayout)
	}
	return values, nil
}

// mergeSQL MERGEs the batch table into a warehouse table: each row of the
// batch, one per key, lands unless the warehouse's row holds a later change,
// so that a batch merged twice changes nothing, or the table was truncated
// after it. A column the batch did not change keeps the warehouse's value.
// Into a resync's copy, a row keeps the columns it never had a value in,
// those its first change did not change, until a later change gives them.
func mergeSQL(warehouseTable string, table *Table, offsets string, copy bool) string {
	var selected, on, set, insert, values []string
	for i, column := range table.Columns {
		text := fmt.Sprintf(`IFF(SUBSTR(_NULLS, %d, 1) = '1', NULL, %s)`, i+1, batchColumn(i))
		selected = append(selected, fmt.Sprintf(column.Load, text)+" AS "+batchColumn(i))
		name := snowflake.Identifier(column.Name)
		insert, values = append(insert, name), append(values, "S."+batchColumn(i))
		if isKey(table, i) {
			on = append(on, "T."+name+" = S."+batchColumn(i))
			continue
		}
		set = append(set, fmt.Sprintf("%s = IFF(ARRAY_CONTAINS(%s::VARIANT, S._UNCHANGED), T.%s, S.%s)",
			name, quoteLiteral(column.Name), name, batchColumn(i)))
	}
	set = append(set, columnDeleted+" = S._DELETED", columnOffset+" = S._OFFSET", columnChangedAt+" = S._CHANGED_AT", columnSyncedAt+" = CURRENT_TIMESTAMP()")
	insert = append(insert, columnDeleted, columnOffset, columnChangedAt, columnSyncedAt)
	values = append(values, "S._DELETED", "S._OFFSET", "S._CHANGED_AT", "CURRENT_TIMESTAMP()")
	if copy {
		set = append(set, columnUnseen+" = ARRAY_INTERSECTION(T."+columnUnseen+", S._UNCHANGED::ARRAY)")
		insert, values = append(insert, columnUnseen), append(values, "S._UNCHANGED::ARRAY")
	}
	selected = append(selected,
		"PARSE_JSON(_UNCHANGED) AS _UNCHANGED", "_OFFSET::NUMBER(38,0) AS _OFFSET", "_DELETED::BOOLEAN AS _DELETED",
		"TO_TIMESTAMP_TZ(_CHANGED_AT, '"+timestampFormat+"') AS _CHANGED_AT")
	return "MERGE INTO " + snowflake.Identifier(warehouseTable) + " T USING (SELECT " + strings.Join(selected, ", ") +
		" FROM " + batchTable + " WHERE _OFFSET::NUMBER(38,0) > COALESCE((SELECT MAX(TRUNCATED_AT) FROM " + offsets + " WHERE TABLE_NAME = ?), -1)" +
		") S ON " + strings.Join(on, " AND ") +
		" WHEN MATCHED AND S._OFFSET > T." + columnOffset + " THEN UPDATE SET " + strings.Join(set, ", ") +
		" WHEN NOT MATCHED THEN INSERT (" + strings.Join(insert, ", ") + ") VALUES (" + strings.Join(values, ", ") + ")"
}

// truncateSQL marks every row of a warehouse table that a truncate at an
// offset deleted, keeping its last values.
func truncateSQL(warehouseTable string) string {
	return "UPDATE " + snowflake.Identifier(warehouseTable) + " SET " + columnDeleted + " = TRUE, " + columnOffset + " = ?, " +
		columnChangedAt + " = TO_TIMESTAMP_TZ(?, '" + timestampFormat + "'), " + columnSyncedAt + " = CURRENT_TIMESTAMP() WHERE " + columnOffset + " < ?"
}

// positionSQL records where a table's merges have got to, never moving
// them back: a sink thought dead but still running, on a node cut off from
// the cluster, cannot. It records nothing outside a transaction: were the
// transaction to end before it, rolled back by the sink after an error
// whose request still runs, or aborted by another sink, it would otherwise
// commit the position without the batch. A resync's copy only updates its
// row, which its attempt's start inserted, so that a sink still running an
// attempt that is over cannot bring it back, and records whether it merged
// into its table.
func positionSQL(offsets string, w write) string {
	statement := "MERGE INTO " + offsets + ` T USING (SELECT ? AS TABLE_NAME, ? AS TOPIC, ? AS TOPIC_ID, ? AS PARTITION, ? AS NEXT_OFFSET, ? AS TRUNCATED_AT
    WHERE CURRENT_TRANSACTION() IS NOT NULL) S
  ON T.TABLE_NAME = S.TABLE_NAME AND T.PARTITION = S.PARTITION
  WHEN MATCHED AND S.NEXT_OFFSET > T.NEXT_OFFSET THEN UPDATE SET NEXT_OFFSET = S.NEXT_OFFSET, TRUNCATED_AT = GREATEST(T.TRUNCATED_AT, S.TRUNCATED_AT)`
	if w.copy {
		return statement + ", RESYNC_MERGED = T.RESYNC_MERGED OR " + strings.ToUpper(strconv.FormatBool(w.merged))
	}
	return statement + `
  WHEN NOT MATCHED THEN INSERT (TABLE_NAME, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, TRUNCATED_AT)
    VALUES (S.TABLE_NAME, S.TOPIC, S.TOPIC_ID, S.PARTITION, S.NEXT_OFFSET, S.TRUNCATED_AT)`
}

// write is where a transaction writes: a warehouse table, or a resync's
// copy, and whether into its table.
type write struct {
	copy, merged bool
}

// Merge MERGEs the loaded batch into the warehouse table and records the
// table's new position, in one request and one transaction, which Snowflake
// finishes even if the sink is gone meanwhile (CHA-89). It returns how many
// of the warehouse table's rows changed.
func (s *Session) Merge(ctx context.Context, warehouseTable string, table *Table, to Position, copy bool) (int64, error) {
	return s.commit(ctx, mergeSQL(warehouseTable, table, s.offsets, copy), []any{warehouseTable}, warehouseTable, to, write{copy: copy, merged: true})
}

// Truncate marks the rows a truncate at an offset deleted, and records the
// table's new position with the truncate, before which no change lands
// any longer, in one request and one transaction.
func (s *Session) Truncate(ctx context.Context, warehouseTable string, offset int64, committedAt time.Time, to Position, copy bool) (int64, error) {
	to.TruncatedAt = max(to.TruncatedAt, offset)
	return s.commit(ctx, truncateSQL(warehouseTable), []any{offset, committedAt.UTC().Format(timestampLayout), offset}, warehouseTable, to, write{copy: copy, merged: true})
}

// Record records a table's position alone, as after a truncate before any
// of the table's changes merged, when the warehouse table holds none of its
// rows.
func (s *Session) Record(ctx context.Context, warehouseTable string, to Position, copy bool) error {
	_, err := s.commit(ctx, "", nil, warehouseTable, to, write{copy: copy})
	return err
}

// commit runs a statement, if any, and the position's in one transaction,
// after the lock, sent as one request, and returns how many rows the
// statement changed. A statement that fails leaves its transaction open in
// the session, holding its locks, so it is rolled back.
func (s *Session) commit(ctx context.Context, statement string, args []any, warehouseTable string, to Position, w write) (int64, error) {
	statements := []string{"BEGIN", lockSQL(s.offsets)}
	if statement != "" {
		statements = append(statements, statement)
	}
	statements = append(statements, positionSQL(s.offsets, w), "COMMIT")
	multi, err := sf.WithMultiStatement(ctx, len(statements))
	if err != nil {
		return 0, err
	}
	args = append(args, warehouseTable, to.Topic, to.TopicID, to.Partition, to.Next, to.TruncatedAt)
	changed, err := s.run(multi, strings.Join(statements, "; ")+";", args, 2)
	if err != nil {
		if _, rollback := s.conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK"); rollback != nil {
			return 0, errors.Join(err, fmt.Errorf("roll back: %w", rollback))
		}
		return 0, err
	}
	if statement == "" {
		return 0, nil
	}
	return changed, nil
}

// run runs a request of several statements and returns how many rows the
// one at index changed, from its result: the MERGE's rows inserted and
// updated, or the UPDATE's.
func (s *Session) run(ctx context.Context, request string, args []any, index int) (int64, error) {
	rows, err := s.conn.QueryContext(ctx, request, args...)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()
	var changed int64
	for i := 0; ; i++ {
		if i == index {
			if changed, err = countChanged(rows); err != nil {
				return 0, err
			}
		}
		for rows.Next() {
		}
		if err := rows.Err(); err != nil {
			return 0, err
		}
		if !rows.NextResultSet() {
			break
		}
	}
	return changed, rows.Err()
}

// countChanged reads a DML statement's result: a row of counts, such as
// "number of rows inserted" and "number of rows updated".
func countChanged(rows *sql.Rows) (int64, error) {
	columns, err := rows.Columns()
	if err != nil || !rows.Next() {
		return 0, errors.Join(err, rows.Err())
	}
	counts := make([]sql.NullInt64, len(columns))
	pointers := make([]any, len(columns))
	for i := range counts {
		pointers[i] = &counts[i]
	}
	if err := rows.Scan(pointers...); err != nil {
		return 0, err
	}
	var changed int64
	for i, column := range columns {
		switch strings.ToLower(column) {
		case "number of rows inserted", "number of rows updated", "number of rows deleted":
			changed += counts[i].Int64
		}
	}
	return changed, nil
}

// quoteLiteral quotes a Snowflake string literal.
func quoteLiteral(value string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(value) + "'"
}
