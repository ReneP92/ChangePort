package sink

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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
	columnPartition = "_CHANGEPORT_PARTITION"
)

// partitionColumnSQL defines the partition column of a warehouse table and a
// copy. Its default fills the rows of tables made before it, of one-partition
// topics, and the inserts of a sink of an earlier version.
const partitionColumnSQL = columnPartition + " NUMBER(10,0) NOT NULL DEFAULT 0"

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

// Position is where a table's merges have got to in its topic, partition
// by partition: the offsets table has a row of each.
type Position struct {
	Topic   string
	TopicID string
	// Partitions are the topic's partitions' positions, by partition, as
	// many as the topic had when the table started.
	Partitions []PartitionPosition
}

// PartitionPosition is where a table's merges have got to in a partition:
// the next offset to merge, and the offset of the latest truncate in it,
// before which no change of the partition lands.
type PartitionPosition struct {
	Next        int64
	TruncatedAt int64
}

// startPosition is the position of a table that starts at the beginning of
// a topic of n partitions.
func startPosition(topic, topicID string, n int) Position {
	p := Position{Topic: topic, TopicID: topicID, Partitions: make([]PartitionPosition, n)}
	for i := range p.Partitions {
		p.Partitions[i].TruncatedAt = -1
	}
	return p
}

// clone returns a copy of the position whose partitions it may change.
func (p Position) clone() Position {
	p.Partitions = slices.Clone(p.Partitions)
	return p
}

// nexts returns each partition's next offset.
func (p Position) nexts() []int64 {
	next := make([]int64, len(p.Partitions))
	for i, partition := range p.Partitions {
		next[i] = partition.Next
	}
	return next
}

// movedTo returns the position with each partition's next offset moved on
// to next's, never back.
func (p Position) movedTo(next []int64) Position {
	p = p.clone()
	for i := range p.Partitions {
		p.Partitions[i].Next = max(p.Partitions[i].Next, next[i])
	}
	return p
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
	rows, err := s.conn.QueryContext(ctx, "SELECT TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, TRUNCATED_AT FROM "+s.offsets+" WHERE TABLE_NAME = ? ORDER BY PARTITION", //nolint:gosec // G202: a constant name
		warehouseTable)
	if err != nil {
		return Position{}, false, err
	}
	defer func() { _ = rows.Close() }()
	var p Position
	for rows.Next() {
		var partition int32
		var at PartitionPosition
		if err := rows.Scan(&p.Topic, &p.TopicID, &partition, &at.Next, &at.TruncatedAt); err != nil {
			return Position{}, false, err
		}
		if int(partition) != len(p.Partitions) {
			return Position{}, false, fmt.Errorf("the offsets table has no row of partition %d of %s", len(p.Partitions), warehouseTable)
		}
		p.Partitions = append(p.Partitions, at)
	}
	if err := rows.Err(); err != nil {
		return Position{}, false, err
	}
	return p, len(p.Partitions) > 0, nil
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
		columnChangedAt+" TIMESTAMP_TZ(6)", columnSyncedAt+" TIMESTAMP_TZ(6) NOT NULL", partitionColumnSQL)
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
// deletes, commit times, unchanged columns and partitions. A batch of more values than
// gosnowflake binds as arrays itself goes as a file, put on the session's
// stage and copied, which CHA-89's spike found faster.
func (s *Session) Load(ctx context.Context, table *Table, rows []Row) error {
	var columns []string
	for i := range table.Columns {
		columns = append(columns, batchColumn(i)+" TEXT")
	}
	columns = append(columns, "_NULLS TEXT", "_UNCHANGED TEXT", "_OFFSET TEXT", "_DELETED TEXT", "_CHANGED_AT TEXT", "_PARTITION TEXT")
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
	values := make([][]string, n+6)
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
		values[n+5][r] = strconv.FormatInt(int64(row.Partition), 10)
	}
	return values, nil
}

// batchSelect selects the batch table's rows as a warehouse table's columns
// take them, with each row's partition: every column, or the key's alone.
func batchSelect(table *Table, keyOnly bool) []string {
	var selected []string
	for i, column := range table.Columns {
		if keyOnly && !isKey(table, i) {
			continue
		}
		text := fmt.Sprintf(`IFF(SUBSTR(_NULLS, %d, 1) = '1', NULL, %s)`, i+1, batchColumn(i))
		selected = append(selected, fmt.Sprintf(column.Load, text)+" AS "+batchColumn(i))
	}
	selected = append(selected, "_OFFSET::NUMBER(38,0) AS _OFFSET", "_PARTITION::NUMBER(10,0) AS _PARTITION")
	if keyOnly {
		return selected
	}
	return append(selected,
		"PARSE_JSON(_UNCHANGED) AS _UNCHANGED", "_DELETED::BOOLEAN AS _DELETED",
		"TO_TIMESTAMP_TZ(_CHANGED_AT, '"+timestampFormat+"') AS _CHANGED_AT")
}

// keyJoin joins a warehouse table's rows, T, to the batch's, S, by key.
func keyJoin(table *Table) string {
	var on []string
	for _, i := range table.Key {
		on = append(on, "T."+snowflake.Identifier(table.Columns[i].Name)+" = S."+batchColumn(i))
	}
	return strings.Join(on, " AND ")
}

// mergeSQL MERGEs the batch table into a warehouse table: each row of the
// batch, one per key, lands unless the warehouse's row holds a later change,
// so that a batch merged twice changes nothing, or its partition was
// truncated after it. A column the batch did not change keeps the
// warehouse's value. Into a resync's copy, a row keeps the columns it never
// had a value in, those its first change did not change, until a later
// change gives them. Guarded, it merges nothing unless no key of the batch
// moved partitions, as movedSQL counts them.
func mergeSQL(warehouseTable string, table *Table, offsets string, copy, guarded bool) string {
	var set, insert, values []string
	for i, column := range table.Columns {
		name := snowflake.Identifier(column.Name)
		insert, values = append(insert, name), append(values, "S."+batchColumn(i))
		if isKey(table, i) {
			continue
		}
		set = append(set, fmt.Sprintf("%s = IFF(ARRAY_CONTAINS(%s::VARIANT, S._UNCHANGED), T.%s, S.%s)",
			name, quoteLiteral(column.Name), name, batchColumn(i)))
	}
	set = append(set, columnDeleted+" = S._DELETED", columnOffset+" = S._OFFSET", columnChangedAt+" = S._CHANGED_AT",
		columnSyncedAt+" = CURRENT_TIMESTAMP()", columnPartition+" = S._PARTITION")
	insert = append(insert, columnDeleted, columnOffset, columnChangedAt, columnSyncedAt, columnPartition)
	values = append(values, "S._DELETED", "S._OFFSET", "S._CHANGED_AT", "CURRENT_TIMESTAMP()", "S._PARTITION")
	if copy {
		set = append(set, columnUnseen+" = ARRAY_INTERSECTION(T."+columnUnseen+", S._UNCHANGED::ARRAY)")
		insert, values = append(insert, columnUnseen), append(values, "S._UNCHANGED::ARRAY")
	}
	where := "B._OFFSET > COALESCE(O.TRUNCATED_AT, -1)"
	if guarded {
		where += " AND $MOVED = 0"
	}
	return "MERGE INTO " + snowflake.Identifier(warehouseTable) + " T USING (SELECT B.* FROM (SELECT " + strings.Join(batchSelect(table, false), ", ") +
		" FROM " + batchTable + ") B LEFT JOIN " + offsets + " O ON O.TABLE_NAME = ? AND O.PARTITION = B._PARTITION WHERE " + where +
		") S ON " + keyJoin(table) +
		" WHEN MATCHED AND S._OFFSET > T." + columnOffset + " THEN UPDATE SET " + strings.Join(set, ", ") +
		" WHEN NOT MATCHED THEN INSERT (" + strings.Join(insert, ", ") + ") VALUES (" + strings.Join(values, ", ") + ")"
}

// movedSQL sets MOVED to how many of the batch's keys the warehouse table
// holds from another partition than the batch's change of them, which a
// topic's writers hashing keys alike never makes: the key's changes are no
// longer in one partition's order.
func movedSQL(warehouseTable string, table *Table) string {
	return "SET MOVED = (SELECT COUNT(*) FROM (" + movedRowsSQL(warehouseTable, table, "1") + "))"
}

// movedRowsSQL selects, of the batch's rows whose key moved partitions, the
// columns given.
func movedRowsSQL(warehouseTable string, table *Table, columns string) string {
	return "SELECT " + columns + " FROM (SELECT " + strings.Join(batchSelect(table, true), ", ") + " FROM " + batchTable + ") S JOIN " +
		snowflake.Identifier(warehouseTable) + " T ON " + keyJoin(table) + " WHERE T." + columnPartition + " IS DISTINCT FROM S._PARTITION"
}

// truncateSQL marks every row of a warehouse table that a truncate at an
// offset deleted, keeping its last values. Only a topic of one partition
// orders a truncate against every change, so only its truncates land.
func truncateSQL(warehouseTable string) string {
	return "UPDATE " + snowflake.Identifier(warehouseTable) + " SET " + columnDeleted + " = TRUE, " + columnOffset + " = ?, " +
		columnChangedAt + " = TO_TIMESTAMP_TZ(?, '" + timestampFormat + "'), " + columnSyncedAt + " = CURRENT_TIMESTAMP() WHERE " + columnOffset + " < ?"
}

// positionSQL records where a table's merges have got to in each of its
// topic's partitions, never moving them back: a sink thought dead but still
// running, on a node cut off from the cluster, cannot. It records nothing
// outside a transaction: were the transaction to end before it, rolled back
// by the sink after an error whose request still runs, or aborted by another
// sink, it would otherwise commit the position without the batch. A resync's
// copy only updates its rows, which its attempt's start inserted, so that a
// sink still running an attempt that is over cannot bring them back, and
// records on every row whether it merged into its table. Guarded, it records
// nothing unless no key of the batch moved partitions.
func positionSQL(offsets string, w write, partitions int) string {
	rows := strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?, ?, ?), ", partitions), ", ")
	where := "CURRENT_TRANSACTION() IS NOT NULL"
	if w.moved != "" {
		where += " AND $MOVED = 0"
	}
	statement := "MERGE INTO " + offsets + ` T USING (SELECT COLUMN1 AS TABLE_NAME, COLUMN2 AS TOPIC, COLUMN3 AS TOPIC_ID, COLUMN4 AS PARTITION, COLUMN5 AS NEXT_OFFSET, COLUMN6 AS TRUNCATED_AT
    FROM VALUES ` + rows + ` WHERE ` + where + `) S
  ON T.TABLE_NAME = S.TABLE_NAME AND T.PARTITION = S.PARTITION
  WHEN MATCHED THEN UPDATE SET NEXT_OFFSET = GREATEST(T.NEXT_OFFSET, S.NEXT_OFFSET), TRUNCATED_AT = GREATEST(T.TRUNCATED_AT, S.TRUNCATED_AT)`
	if w.copy {
		return statement + ", RESYNC_MERGED = T.RESYNC_MERGED OR " + strings.ToUpper(strconv.FormatBool(w.merged))
	}
	return statement + `
  WHEN NOT MATCHED THEN INSERT (TABLE_NAME, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET, TRUNCATED_AT)
    VALUES (S.TABLE_NAME, S.TOPIC, S.TOPIC_ID, S.PARTITION, S.NEXT_OFFSET, S.TRUNCATED_AT)`
}

// write is where a transaction writes: a warehouse table, or a resync's
// copy, and whether into its table; and for a merge whose keys may have
// moved partitions, the statement that counts them first.
type write struct {
	copy, merged bool
	moved        string
}

// Merge MERGEs the loaded batch into the warehouse table and records the
// table's new position, in one request and one transaction, which Snowflake
// finishes even if the sink is gone meanwhile (CHA-89). It returns how many
// of the warehouse table's rows changed. Of a topic of several partitions,
// it first counts the batch's keys that moved partitions, and if any did,
// merges and records nothing, and says so.
func (s *Session) Merge(ctx context.Context, warehouseTable string, table *Table, to Position, copy bool) (merged int64, moved bool, err error) {
	w := write{copy: copy, merged: true}
	if len(to.Partitions) > 1 {
		w.moved = movedSQL(warehouseTable, table)
	}
	changed, movedKeys, err := s.commit(ctx, mergeSQL(warehouseTable, table, s.offsets, copy, w.moved != ""), []any{warehouseTable}, warehouseTable, to, w)
	return changed, movedKeys > 0, err
}

// MovedRows returns the partitions and offsets of the loaded batch's rows
// whose keys the warehouse table holds from another partition.
func (s *Session) MovedRows(ctx context.Context, warehouseTable string, table *Table) ([]Row, error) {
	rows, err := s.conn.QueryContext(ctx, movedRowsSQL(warehouseTable, table, "S._PARTITION, S._OFFSET"))
	if err != nil {
		return nil, fmt.Errorf("read the keys that moved partitions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var moved []Row
	for rows.Next() {
		var row Row
		if err := rows.Scan(&row.Partition, &row.Offset); err != nil {
			return nil, err
		}
		moved = append(moved, row)
	}
	return moved, rows.Err()
}

// Truncate marks the rows a truncate at an offset of a topic's one partition
// deleted, and records the table's new position with the truncate, before
// which no change lands any longer, in one request and one transaction.
func (s *Session) Truncate(ctx context.Context, warehouseTable string, offset int64, committedAt time.Time, to Position, copy bool) (int64, error) {
	to = to.clone()
	to.Partitions[0].TruncatedAt = max(to.Partitions[0].TruncatedAt, offset)
	changed, _, err := s.commit(ctx, truncateSQL(warehouseTable), []any{offset, committedAt.UTC().Format(timestampLayout), offset}, warehouseTable, to, write{copy: copy, merged: true})
	return changed, err
}

// Record records a table's position alone, as after a truncate before any
// of the table's changes merged, when the warehouse table holds none of its
// rows.
func (s *Session) Record(ctx context.Context, warehouseTable string, to Position, copy bool) error {
	_, _, err := s.commit(ctx, "", nil, warehouseTable, to, write{copy: copy})
	return err
}

// commit runs a statement, if any, and the position's in one transaction,
// after the lock, sent as one request, and returns how many rows the
// statement changed, and for a merge that counts the keys that moved
// partitions, how many did. A statement that fails leaves its transaction
// open in the session, holding its locks, so it is rolled back.
func (s *Session) commit(ctx context.Context, statement string, args []any, warehouseTable string, to Position, w write) (changed, moved int64, err error) {
	statements := []string{"BEGIN", lockSQL(s.offsets)}
	if w.moved != "" {
		statements = append(statements, w.moved)
	}
	changedAt := -1
	if statement != "" {
		changedAt = len(statements)
		statements = append(statements, statement)
	}
	statements = append(statements, positionSQL(s.offsets, w, len(to.Partitions)))
	movedAt := -1
	if w.moved != "" {
		movedAt = len(statements)
		statements = append(statements, "SELECT $MOVED")
	}
	statements = append(statements, "COMMIT")
	multi, err := sf.WithMultiStatement(ctx, len(statements))
	if err != nil {
		return 0, 0, err
	}
	for partition, at := range to.Partitions {
		args = append(args, warehouseTable, to.Topic, to.TopicID, partition, at.Next, at.TruncatedAt)
	}
	changed, moved, err = s.run(multi, strings.Join(statements, "; ")+";", args, changedAt, movedAt)
	if err != nil {
		if _, rollback := s.conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK"); rollback != nil {
			return 0, 0, errors.Join(err, fmt.Errorf("roll back: %w", rollback))
		}
		return 0, 0, err
	}
	return changed, moved, nil
}

// run runs a request of several statements and returns how many rows the
// one at changedAt changed, from its result: the MERGE's rows inserted and
// updated, or the UPDATE's; and the number the one at valueAt selected.
// Either index may be -1, for none.
func (s *Session) run(ctx context.Context, request string, args []any, changedAt, valueAt int) (changed, value int64, err error) {
	rows, err := s.conn.QueryContext(ctx, request, args...)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = rows.Close() }()
	for i := 0; ; i++ {
		switch i {
		case changedAt:
			if changed, err = countChanged(rows); err != nil {
				return 0, 0, err
			}
		case valueAt:
			if rows.Next() {
				var n sql.NullInt64
				if err := rows.Scan(&n); err != nil {
					return 0, 0, err
				}
				value = n.Int64
			}
		}
		for rows.Next() {
		}
		if err := rows.Err(); err != nil {
			return 0, 0, err
		}
		if !rows.NextResultSet() {
			break
		}
	}
	return changed, value, rows.Err()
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
