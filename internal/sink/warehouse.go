package sink

import (
	"bytes"
	"compress/gzip"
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
// batch too large for its MERGE loads into, and the stage its file is put
// on, when it has one.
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

// defaultInlineBytes is the largest batch, as JSON, that its MERGE takes as
// one bound value by default. It saves the two statements that load the
// batch table, a fifth of what a small batch costs in Snowflake's cloud
// services, which cost as much for one row as for thousands.
const defaultInlineBytes = 256 << 10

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
	// table is the warehouse table the session works on, since take, and
	// destination the name of its destination; offsets is the quoted name
	// of the table's offsets table, copyPrefix starts the names of its
	// resyncs' copies, and retentionDays is its Time Travel.
	table, destination, offsets, copyPrefix string
	retentionDays                           int
	// inlineBytes is the largest batch its MERGE takes itself, and
	// arrayThreshold how many values a larger one binds as arrays at most;
	// one larger still is put on the stage as a file.
	inlineBytes, arrayThreshold int
	// batch is the loaded batch.
	batch batchSource
	// hold, if set, waits until the session may change the table, and has
	// others wait until released (Engine.holdTable).
	hold func() (release func())
}

// batchSource is where a statement reads the loaded batch from: the batch
// table, or the statement's own bound value.
type batchSource struct {
	from string
	args []any
}

// OpenSession opens a session as the destination's user, whose database and
// schema are the account's.
func OpenSession(ctx context.Context, db *sql.DB) (*Session, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	return &Session{conn: conn, inlineBytes: defaultInlineBytes, arrayThreshold: defaultArrayThreshold}, nil
}

// take has the session work on one of a destination's warehouse tables:
// every statement after uses the table's offsets table, and the tables it
// makes for it keep retentionDays of Time Travel.
func (s *Session) take(names snowflake.Names, warehouseTable string, retentionDays int) {
	s.table, s.destination, s.retentionDays = warehouseTable, names.Destination, retentionDays
	s.offsets = snowflake.Identifier(names.OffsetsTable(warehouseTable))
	s.copyPrefix = copyPrefixOf(snowflake.TableKey(warehouseTable))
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

// prepare makes the session's table ready to be caught up: it creates the
// table's offsets table, if there is none, with its lock row, sets its Time
// Travel, and returns the columns the sink added to it after creating it.
func (s *Session) prepare(ctx context.Context) (added []string, err error) {
	if _, err := s.conn.ExecContext(ctx, s.offsetsTableSQL()); err != nil {
		return nil, fmt.Errorf("create the offsets table of %s: %w", s.table, err)
	}
	// Two sinks starting at once may both add it, which does no harm: the
	// lock updates every lock row.
	if _, err := s.conn.ExecContext(ctx, lockRowSQL(s.offsets)); err != nil {
		return nil, fmt.Errorf("add the lock of %s: %w", s.table, err)
	}
	var days int
	err = s.conn.QueryRowContext(ctx, "SELECT RETENTION_TIME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = ?", s.table).Scan(&days)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the Time Travel of %s: %w", s.table, err)
	}
	if changesRetention(days, s.retentionDays) {
		if _, err := s.conn.ExecContext(ctx, "ALTER TABLE "+snowflake.Identifier(s.table)+" SET"+retentionSQL(s.retentionDays)); err != nil {
			return nil, fmt.Errorf("set the Time Travel of %s: %w", s.table, err)
		}
	}
	return s.addedColumns(ctx)
}

// changesRetention reports whether a table of has days of Time Travel gets
// want: none while it streams, and in batch some, but never fewer than the
// table has, as lowering them would delete history the customer keeps.
func changesRetention(has, want int) bool { return (has == 0) != (want == 0) }

// retentionSQL is the Time Travel of a table Changeport makes or changes. A
// table made LIKE another does not take the other's.
func retentionSQL(days int) string { return " DATA_RETENTION_TIME_IN_DAYS = " + strconv.Itoa(days) }

// offsetsTableSQL creates the offsets table of the session's table: the next
// offset of each of its topic's partitions, by the topic's ID, so that a
// topic made again under the same name is told from the old one. A resync's
// copy has rows too (docs/snowflake.md, Resyncing a table), and the sink
// adds one without a table, its lock:
//   - TRUNCATED_AT, the offset of the table's latest truncate, before which
//     no change lands;
//   - REQUEST, of a table's row the resync it last had, or ResyncStart, and
//     of a copy's row the request its attempt serves;
//   - RESYNC_OF, of a copy's row the warehouse table it replaces;
//   - RESYNC_FROM, the offset a resync started from, -1 once a table's
//     start in place is done;
//   - RESYNC_MERGED, whether a copy merged into its table;
//   - RESYNC_FAILED, why a resync failed;
//   - RESYNCED_AT, when a table's last resync was done.
//
// Every merge rewrites it, so it keeps no history, which would be billed.
func (s *Session) offsetsTableSQL() string {
	return "CREATE TRANSIENT TABLE IF NOT EXISTS " + s.offsets + ` (
  TABLE_NAME TEXT NOT NULL, TOPIC TEXT NOT NULL, TOPIC_ID TEXT NOT NULL, PARTITION NUMBER(10,0) NOT NULL, NEXT_OFFSET NUMBER(38,0) NOT NULL,
  TRUNCATED_AT NUMBER(38,0) NOT NULL DEFAULT -1, REQUEST TEXT NOT NULL DEFAULT '', RESYNC_OF TEXT NOT NULL DEFAULT '',
  RESYNC_FROM NUMBER(38,0) NOT NULL DEFAULT -1, RESYNC_MERGED BOOLEAN NOT NULL DEFAULT FALSE, RESYNC_FAILED TEXT NOT NULL DEFAULT '',
  RESYNCED_AT TIMESTAMP_TZ(6), PRIMARY KEY (TABLE_NAME, PARTITION))` + retentionSQL(0) +
		" COMMENT = " + quoteLiteral("How far Changeport's destination "+s.destination+" has got in the warehouse table "+s.table+", which it goes on from: do not change or drop it.")
}

// lockRowSQL adds the offsets table's lock row, if it has none.
func lockRowSQL(offsets string) string {
	return "INSERT INTO " + offsets + ` (TABLE_NAME, TOPIC, TOPIC_ID, PARTITION, NEXT_OFFSET)
  SELECT '', '', '', -1, 0 WHERE NOT EXISTS (SELECT 1 FROM ` + offsets + " WHERE TABLE_NAME = '')"
}

// lockSQL updates the offsets table's lock row, which every transaction on
// its warehouse table does first. Snowflake enforces no primary key, and a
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
// column of those its rows never had a value in. It is transient: Fail-safe
// would bill a week of what each merge replaced, and a resync makes the
// table anew from its source. Every column is nullable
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
	days := s.retentionDays
	if copy {
		days = 0
	}
	_, err := s.conn.ExecContext(ctx, "CREATE TRANSIENT TABLE IF NOT EXISTS "+snowflake.Identifier(warehouseTable)+" (\n  "+strings.Join(columns, ",\n  ")+")"+retentionSQL(days))
	return err
}

// Load has the session's next merges take a folded batch: a text for each of
// the table's columns, with a mask of their nulls, as bound arrays of text
// cannot hold nulls, and the rows' offsets, deletes, commit times, unchanged
// columns and partitions. A small batch goes with the MERGE. Another is put
// into the session's batch table, made anew; one of more values than
// gosnowflake binds as arrays itself as a file, put on the session's stage
// and copied, which CHA-89's spike found faster.
func (s *Session) Load(ctx context.Context, table *Table, rows []Row) error {
	values, err := batchValues(table, rows)
	if err != nil {
		return err
	}
	columns := batchColumns(table)
	inline, ok, err := inlineBatch(columns, values, len(rows), s.inlineBytes)
	if err != nil {
		return err
	}
	if ok {
		s.batch = inline
		return nil
	}
	s.batch = batchSource{from: batchTable}
	if _, err := s.conn.ExecContext(ctx, "CREATE OR REPLACE TEMPORARY TABLE "+batchTable+" ("+strings.Join(columns, " TEXT, ")+" TEXT)"+retentionSQL(0)); err != nil {
		return fmt.Errorf("create the batch table: %w", err)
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
	return s.loadFiles(ctx, values, len(rows))
}

// batchColumns are a batch's columns, in the order of batchValues.
func batchColumns(table *Table) []string {
	var columns []string
	for i := range table.Columns {
		columns = append(columns, batchColumn(i))
	}
	return append(columns, "_NULLS", "_UNCHANGED", "_OFFSET", "_DELETED", "_CHANGED_AT", "_PARTITION")
}

// inlineBatch is a batch of n rows as one bound value, a JSON array of each
// row's values, or false if it takes more than most bytes.
func inlineBatch(columns []string, values [][]string, n, most int) (batchSource, bool, error) {
	size := 0
	for _, column := range values {
		for _, value := range column {
			size += len(value)
		}
	}
	if size > most {
		return batchSource{}, false, nil
	}
	rows := make([][]string, n)
	for r := range rows {
		for i := range values {
			rows[r] = append(rows[r], values[i][r])
		}
	}
	text, err := json.Marshal(rows)
	if err != nil || len(text) > most {
		return batchSource{}, false, err
	}
	selected := make([]string, len(columns))
	for i, column := range columns {
		selected[i] = fmt.Sprintf("VALUE[%d]::TEXT AS %s", i, column)
	}
	return batchSource{from: "(SELECT " + strings.Join(selected, ", ") + " FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?))))", args: []any{string(text)}}, true, nil
}

// batchFileBytes is about how much a file of a batch takes compressed, and
// how much of it an upload to S3 holds at once. The driver holds several
// copies of a file while it uploads it, and by default 64 MiB more, so a
// larger batch goes in several files, one after the other.
const batchFileBytes = 8 << 20

// batchFormat reads no field as null, not even an empty one or \N, as the
// null mask says which are.
const batchFormat = `TYPE = CSV COMPRESSION = GZIP FIELD_OPTIONALLY_ENCLOSED_BY = '"' EMPTY_FIELD_AS_NULL = FALSE NULL_IF = () ESCAPE_UNENCLOSED_FIELD = NONE`

// loadFiles puts the batch's values on the session's stage as compressed CSV
// files and copies them into the batch table.
func (s *Session) loadFiles(ctx context.Context, values [][]string, n int) error {
	if _, err := s.conn.ExecContext(ctx, "CREATE TEMPORARY STAGE IF NOT EXISTS "+batchStage); err != nil {
		return fmt.Errorf("create the batch stage: %w", err)
	}
	// Named one by one, as a batch that failed may have left more files.
	var names []string
	err := eachBatchFile(values, n, batchFileBytes, func(file *bytes.Buffer) error {
		name := fmt.Sprintf("batch%d.csv.gz", len(names))
		names = append(names, "'"+name+"'")
		options := &sf.SnowflakeFileTransferOptions{
			RaisePutGetError:   true, //nolint:staticcheck // SA1019: until the driver always does, a failed upload would seem to work
			MultiPartThreshold: batchFileBytes,
		}
		put := sf.WithFileTransferOptions(sf.WithFileStream(ctx, file), options)
		if _, err := s.conn.ExecContext(put, "PUT 'file:///"+name+"' @"+batchStage+" SOURCE_COMPRESSION = GZIP AUTO_COMPRESS = FALSE OVERWRITE = TRUE"); err != nil {
			return fmt.Errorf("put the batch on the stage: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	load := "COPY INTO " + batchTable + " FROM @" + batchStage + " FILES = (" + strings.Join(names, ", ") + ") FILE_FORMAT = (" + batchFormat + ") PURGE = TRUE" //nolint:gosec // G202: constants and the files' own names
	if _, err := s.conn.ExecContext(ctx, load); err != nil {
		return fmt.Errorf("copy the batch: %w", err)
	}
	return nil
}

// eachBatchFile writes n rows of values as CSV files of about size bytes,
// compressed as they are written, and hands each to put, which must be done
// with it when it returns.
func eachBatchFile(values [][]string, n, size int, put func(file *bytes.Buffer) error) error {
	file := &bytes.Buffer{}
	compressed := gzip.NewWriter(file)
	w := csv.NewWriter(compressed)
	record := make([]string, len(values))
	for row := range n {
		for i := range values {
			record[i] = values[i][row]
		}
		if err := w.Write(record); err != nil {
			return err
		}
		if file.Len() < size && row < n-1 {
			continue
		}
		w.Flush()
		if err := w.Error(); err != nil {
			return err
		}
		if err := compressed.Close(); err != nil {
			return err
		}
		if err := put(file); err != nil {
			return err
		}
		file.Reset()
		compressed.Reset(file)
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

// batchSelect selects a batch's rows as a warehouse table's columns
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

// mergeSQL MERGEs a batch, read from batch, into a warehouse table: each row of the
// batch, one per key, lands unless the warehouse's row holds a later change,
// so that a batch merged twice changes nothing, or its partition was
// truncated after it. A column the batch did not change keeps the
// warehouse's value. Into a resync's copy, a row keeps the columns it never
// had a value in, those its first change did not change, until a later
// change gives them. Guarded, it merges nothing unless no key of the batch
// moved partitions, as movedSQL counts them.
func mergeSQL(warehouseTable string, table *Table, batch, offsets string, copy, guarded bool) string {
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
		" FROM " + batch + ") B LEFT JOIN " + offsets + " O ON O.TABLE_NAME = ? AND O.PARTITION = B._PARTITION WHERE " + where +
		") S ON " + keyJoin(table) +
		" WHEN MATCHED AND S._OFFSET > T." + columnOffset + " THEN UPDATE SET " + strings.Join(set, ", ") +
		" WHEN NOT MATCHED THEN INSERT (" + strings.Join(insert, ", ") + ") VALUES (" + strings.Join(values, ", ") + ")"
}

// movedSQL sets MOVED to how many of the batch's keys the warehouse table
// holds from another partition than the batch's change of them, which a
// topic's writers hashing keys alike never makes: the key's changes are no
// longer in one partition's order.
func movedSQL(warehouseTable string, table *Table, batch string) string {
	return "SET MOVED = (SELECT COUNT(*) FROM (" + movedRowsSQL(warehouseTable, table, batch, "1") + "))"
}

// movedRowsSQL selects, of the batch's rows whose key moved partitions, the
// columns given.
func movedRowsSQL(warehouseTable string, table *Table, batch, columns string) string {
	return "SELECT " + columns + " FROM (SELECT " + strings.Join(batchSelect(table, true), ", ") + " FROM " + batch + ") S JOIN " +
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
// moved partitions, the statement that counts them first, with its bound
// values.
type write struct {
	copy, merged bool
	moved        string
	movedArgs    []any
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
		w.moved, w.movedArgs = movedSQL(warehouseTable, table, s.batch.from), s.batch.args
	}
	args := append(slices.Clone(s.batch.args), warehouseTable)
	changed, movedKeys, err := s.commit(ctx, mergeSQL(warehouseTable, table, s.batch.from, s.offsets, copy, w.moved != ""), args, warehouseTable, to, w)
	return changed, movedKeys > 0, err
}

// MovedRows returns the partitions and offsets of the loaded batch's rows
// whose keys the warehouse table holds from another partition.
func (s *Session) MovedRows(ctx context.Context, warehouseTable string, table *Table) ([]Row, error) {
	rows, err := s.conn.QueryContext(ctx, movedRowsSQL(warehouseTable, table, s.batch.from, "S._PARTITION, S._OFFSET"), s.batch.args...)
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
	args = append(slices.Clone(w.movedArgs), args...)
	for partition, at := range to.Partitions {
		args = append(args, warehouseTable, to.Topic, to.TopicID, partition, at.Next, at.TruncatedAt)
	}
	defer s.waitUntilFree()()
	changed, moved, err = s.run(multi, strings.Join(statements, "; ")+";", args, changedAt, movedAt)
	if err != nil {
		if _, rollback := s.conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK"); rollback != nil {
			return 0, 0, errors.Join(err, fmt.Errorf("roll back: %w", rollback))
		}
		return 0, 0, err
	}
	return changed, moved, nil
}

// waitUntilFree waits until nobody holds the session's table, and holds it
// until released.
func (s *Session) waitUntilFree() (release func()) {
	if s.hold == nil {
		return func() {}
	}
	return s.hold()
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
