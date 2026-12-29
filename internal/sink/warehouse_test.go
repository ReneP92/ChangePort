package sink

import (
	"context"
	"database/sql"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/hamba/avro/v2"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// openSession opens a session of the test account that works on one of the
// destination's warehouse tables.
func openSession(t *testing.T, db *sql.DB, warehouseTable string) *Session {
	t.Helper()
	session, err := OpenSession(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	workOn(t, session, warehouseTable)
	return session
}

func workOn(t *testing.T, session *Session, warehouseTable string) {
	t.Helper()
	session.take(testNames, warehouseTable, 1)
	if _, err := session.prepare(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// offsetsOf is the quoted name of a warehouse table's offsets table.
func offsetsOf(warehouseTable string) string {
	return snowflake.Identifier(testNames.OffsetsTable(warehouseTable))
}

// mergeRows creates the warehouse table, if there is none, and loads and
// merges the rows, recording the position.
func mergeRows(t *testing.T, session *Session, warehouseTable string, table *Table, rows []Row, next int64) int64 {
	t.Helper()
	if session.table != warehouseTable {
		workOn(t, session, warehouseTable)
	}
	if err := session.CreateTable(t.Context(), warehouseTable, table, false); err != nil {
		t.Fatal(err)
	}
	if err := session.Load(t.Context(), table, rows); err != nil {
		t.Fatal(err)
	}
	merged, _, err := session.Merge(t.Context(), warehouseTable, table, onePartition("app.public."+warehouseTable, next, -1), false)
	if err != nil {
		t.Fatal(err)
	}
	return merged
}

// capturedRows folds the captured changes, but for row 5's, whose year
// Snowflake does not hold.
func capturedRows(t *testing.T) (*Table, []Change) {
	t.Helper()
	changes := loadCaptured(t).changes(t)
	return changes[0].Table, append(changes[:3:3], changes[4:]...)
}

// fold folds changes of the table, as the decoder would have decoded them.
func fold(t *testing.T, table *Table, changes []Change) []Row {
	t.Helper()
	for i := range changes {
		changes[i].Table = table
	}
	rows, err := Fold(table, changes)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestEveryTypeMergesAlikeHoweverItLoads(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table, changes := capturedRows(t)
	rows := fold(t, table, changes)
	inline, arrays, files := openSession(t, db, "INLINE"), openSession(t, db, "ARRAYS"), openSession(t, db, "FILES")
	arrays.inlineBytes, files.inlineBytes, files.arrayThreshold = 0, 0, 0

	if merged := mergeRows(t, arrays, "ARRAYS", table, rows, 10); merged != int64(len(rows)) {
		t.Errorf("merged %d rows, want %d", merged, len(rows))
	}
	mergeRows(t, files, "FILES", table, rows, 10)
	mergeRows(t, inline, "INLINE", table, rows, 10)

	// All land every column alike: no table has a row another lacks.
	for _, pair := range [][2]string{{"ARRAYS", "FILES"}, {"FILES", "ARRAYS"}, {"ARRAYS", "INLINE"}, {"INLINE", "ARRAYS"}} {
		if differ := query(t, db, "SELECT COUNT(*) FROM (SELECT * EXCLUDE ("+columnSyncedAt+") FROM "+pair[0]+
			" MINUS SELECT * EXCLUDE ("+columnSyncedAt+") FROM "+pair[1]+")"); differ != "0" {
			t.Errorf("%s has %s rows %s does not", pair[0], differ, pair[1])
		}
	}
	got := query(t, db, "SELECT ID, I4, LENGTH(BIG), "+columnDeleted+", "+columnOffset+", TO_VARCHAR("+columnChangedAt+", 'YYYY') FROM ARRAYS ORDER BY ID")
	want := "1 2147483646 64000 false 6 2026\n2 2 5 true 7 2026\n3 <null> <null> false 9 2026\n4 <null> <null> false 2 2026\n6 <null> <null> false 4 2026"
	if got != want {
		t.Errorf("rows\n%s\nwant\n%s", got, want)
	}
	// Row 3 was inserted with only its key: every other column is null.
	var notNull []string
	for _, column := range table.Columns[1:] {
		notNull = append(notNull, "IFF("+snowflake.Identifier(column.Name)+" IS NULL, 0, 1)")
	}
	if values := query(t, db, "SELECT "+strings.Join(notNull, " + ")+" FROM ARRAYS WHERE ID = 3"); values != "0" {
		t.Errorf("row 3 has values besides its key")
	}
	if position, ok, err := arrays.Position(t.Context(), "ARRAYS"); err != nil || !ok || position.only().Next != 10 || position.TopicID != "topic-1" || position.only().TruncatedAt != -1 {
		t.Errorf("position %+v, %t, %v", position, ok, err)
	}

	// A batch merged again, as after a crash before the sink learned it
	// committed, changes nothing; nor does an earlier position move it back.
	synced := query(t, db, "SELECT MAX("+columnSyncedAt+") FROM ARRAYS")
	if merged := mergeRows(t, arrays, "ARRAYS", table, rows, 5); merged != 0 {
		t.Errorf("merged %d rows again, want none", merged)
	}
	if again := query(t, db, "SELECT MAX("+columnSyncedAt+") FROM ARRAYS"); again != synced {
		t.Errorf("rows written again at %s", again)
	}
	if position, _, _ := arrays.Position(t.Context(), "ARRAYS"); position.only().Next != 10 {
		t.Errorf("an earlier batch moved the position to %d", position.only().Next)
	}
}

func TestUnchangedValuesKeepTheWarehouses(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table, changes := capturedRows(t)
	session := openSession(t, db, "NOTES")
	// The snapshot first, then the update and the delete in a batch of
	// their own, which do not have row 1's large value or row 2's columns.
	mergeRows(t, session, "TYPES", table, fold(t, table, changes[:4]), 5)
	mergeRows(t, session, "TYPES", table, fold(t, table, changes[4:6]), 8)
	got := query(t, db, "SELECT ID, I4, LENGTH(BIG), "+columnDeleted+" FROM TYPES WHERE ID IN (1, 2) ORDER BY ID")
	if want := "1 2147483646 64000 false\n2 2 5 true"; got != want {
		t.Errorf("rows\n%s\nwant\n%s", got, want)
	}
}

// textTable is a table of a key and a text, for the tests' own changes.
func textTable(t *testing.T) *Table {
	t.Helper()
	id, err := snowflake.ColumnFor("id", avro.MustParse(`"long"`))
	if err != nil {
		t.Fatal(err)
	}
	note, err := snowflake.ColumnFor("note", avro.MustParse(`["null", "string"]`))
	if err != nil {
		t.Fatal(err)
	}
	return &Table{Columns: []snowflake.Column{id, note}, Fields: []string{"id", "note"}, Key: []int{0}}
}

func textChange(offset, id int64, op Op, note any) Change {
	row := map[string]any{"id": id}
	if note != nil {
		row["note"] = map[string]any{"string": note}
	}
	return Change{Offset: offset, Op: op, Row: row, CommittedAt: time.Date(2026, 11, 29, 12, 0, 0, int(offset)*1000, time.UTC)}
}

func TestNullsAreNotEmptyTexts(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table := textTable(t)
	rows := fold(t, table, []Change{
		textChange(0, 1, OpCreate, ""), textChange(1, 2, OpCreate, nil), textChange(2, 3, OpCreate, `a "quoted", multi-line`+"\nnote, with \\ and '"),
		textChange(3, 4, OpCreate, `\N`), textChange(4, 5, OpCreate, "NULL"),
	})
	inline, arrays, files := openSession(t, db, "INLINE"), openSession(t, db, "ARRAYS"), openSession(t, db, "FILES")
	arrays.inlineBytes, files.inlineBytes, files.arrayThreshold = 0, 0, 0
	mergeRows(t, inline, "INLINE", table, rows, 3)
	mergeRows(t, arrays, "ARRAYS", table, rows, 3)
	mergeRows(t, files, "FILES", table, rows, 3)
	for _, name := range []string{"INLINE", "ARRAYS", "FILES"} {
		got := query(t, db, "SELECT ID, NOTE IS NULL, LENGTH(NOTE), NOTE = ? FROM "+name+" ORDER BY ID", `a "quoted", multi-line`+"\nnote, with \\ and '")
		if want := "1 false 0 false\n2 true <null> <null>\n3 false 41 true\n4 false 2 false\n5 false 4 false"; got != want {
			t.Errorf("%s:\n%s\nwant\n%s", name, got, want)
		}
	}
}

// Texts JSON escapes, or cannot hold, land as they are.
func TestUnusualTextsLandAlikeHoweverTheyLoad(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table := textTable(t)
	texts := []string{
		"<a href='x'>&amp;</a>", `\u0041 \x41 \`, "tab\tand\x01control\x1f\x7f", "line\u2028and\u2029paragraph",
		"\U0001F600 caf\u00e9 cafe\u0301", "nul\x00inside", `{"a": [1, null]}`, " spaces ",
	}
	var changes []Change
	for i, text := range texts {
		changes = append(changes, textChange(int64(i), int64(i), OpCreate, text))
	}
	rows := fold(t, table, changes)
	inline, arrays := openSession(t, db, "INLINE"), openSession(t, db, "ARRAYS")
	arrays.inlineBytes = 0
	mergeRows(t, inline, "INLINE", table, rows, 3)
	mergeRows(t, arrays, "ARRAYS", table, rows, 3)
	for i, text := range texts {
		for _, name := range []string{"INLINE", "ARRAYS"} {
			if got, want := query(t, db, "SELECT HEX_ENCODE(NOTE) FROM "+name+" WHERE ID = ?", i), strings.ToUpper(hex.EncodeToString([]byte(text))); got != want {
				t.Errorf("%s holds %q as %s, want %s", name, text, got, want)
			}
		}
	}
}

func TestATruncateMarksEveryRowDeleted(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table := textTable(t)
	session := openSession(t, db, "NOTES")
	before := []Change{textChange(0, 1, OpCreate, "a"), textChange(1, 2, OpCreate, "b"), textChange(2, 2, OpDelete, nil)}
	mergeRows(t, session, "NOTES", table, fold(t, table, before), 3)

	at := time.Date(2026, 11, 29, 13, 0, 0, 0, time.UTC)
	marked, err := session.Truncate(t.Context(), "NOTES", 4, at, onePartition("app.public.notes", 5, -1), false)
	if err != nil {
		t.Fatal(err)
	}
	if marked != 2 {
		t.Errorf("marked %d rows, want both", marked)
	}
	state := func() string {
		return query(t, db, "SELECT ID, NOTE, "+columnDeleted+", "+columnOffset+", TO_VARCHAR("+columnChangedAt+", 'HH24:MI') FROM NOTES ORDER BY ID")
	}
	want := "1 a true 4 13:00\n2 b true 4 13:00"
	if got := state(); got != want {
		t.Fatalf("after the truncate:\n%s\nwant\n%s", got, want)
	}
	if position, _, _ := session.Position(t.Context(), "NOTES"); position.only().Next != 5 || position.only().TruncatedAt != 4 {
		t.Errorf("position %+v", position)
	}

	// A change from before the truncate, as a second sink thought dead
	// still merges, does not land, even of a key the table never had; one
	// after it does.
	mergeRows(t, session, "NOTES", table, fold(t, table, []Change{textChange(3, 3, OpCreate, "c"), textChange(1, 2, OpCreate, "b")}), 4)
	if got := state(); got != want {
		t.Errorf("after an older batch:\n%s\nwant\n%s", got, want)
	}
	mergeRows(t, session, "NOTES", table, fold(t, table, []Change{textChange(5, 1, OpCreate, "a again")}), 6)
	if got := state(); !strings.HasPrefix(got, "1 a again false 5 ") {
		t.Errorf("after an insert after the truncate:\n%s", got)
	}

	// The truncate again changes nothing.
	if marked, err := session.Truncate(t.Context(), "NOTES", 4, at, onePartition("app.public.notes", 5, 4), false); err != nil || marked != 0 {
		t.Errorf("the truncate again marked %d rows, %v", marked, err)
	}
}

func TestThePositionLandsOnlyInATransaction(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	session := openSession(t, db, "NOTES")
	// As when the transaction ended before the position's statement, which
	// then runs alone.
	if _, err := session.conn.ExecContext(t.Context(), positionSQL(session.offsets, write{}, 1), "NOTES", "app.public.notes", "topic-1", 0, 10, -1); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := session.Position(t.Context(), "NOTES"); ok || err != nil {
		t.Errorf("the position landed outside a transaction: %t, %v", ok, err)
	}
	if err := session.Record(t.Context(), "NOTES", onePartition("app.public.notes", 10, -1), false); err != nil {
		t.Fatal(err)
	}
	if position, ok, err := session.Position(t.Context(), "NOTES"); !ok || err != nil || position.only().Next != 10 {
		t.Errorf("in a transaction: %+v, %t, %v", position, ok, err)
	}
}

// Merges of a destination's tables wait only for those of the same table,
// as another sink's.
func TestTablesMergeSideBySide(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table := textTable(t)
	rows := fold(t, table, []Change{textChange(0, 1, OpCreate, "a")})
	holder, orders, customers := openSession(t, db, "ORDERS"), openSession(t, db, "ORDERS"), openSession(t, db, "CUSTOMERS")
	merge := func(ctx context.Context, session *Session) error {
		if err := session.CreateTable(ctx, session.table, table, false); err != nil {
			return err
		}
		if err := session.Load(ctx, table, rows); err != nil {
			return err
		}
		_, _, err := session.Merge(ctx, session.table, table, onePartition("app.public.notes", 1, -1), false)
		return err
	}
	for _, statement := range []string{"BEGIN", lockSQL(holder.offsets)} {
		if _, err := holder.conn.ExecContext(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
	soon, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if err := merge(soon, customers); err != nil {
		t.Fatalf("a merge into CUSTOMERS beside a transaction on ORDERS: %v", err)
	}
	merged := make(chan error, 1)
	go func() { merged <- merge(t.Context(), orders) }()
	select {
	case err := <-merged:
		t.Fatalf("a merge into ORDERS did not wait for another's transaction: %v", err)
	case <-time.After(15 * time.Second):
	}
	if _, err := holder.conn.ExecContext(t.Context(), "COMMIT"); err != nil {
		t.Fatal(err)
	}
	if err := <-merged; err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"ORDERS", "CUSTOMERS"} {
		if got := query(t, db, "SELECT COUNT(*) FROM "+name); got != "1" {
			t.Errorf("%s has %s rows, want 1", name, got)
		}
	}
}

func TestChangesRetention(t *testing.T) {
	for _, c := range []struct {
		has, want int
		changes   bool
	}{{0, 0, false}, {1, 0, true}, {30, 0, true}, {0, 1, true}, {1, 1, false}, {30, 1, false}} {
		if got := changesRetention(c.has, c.want); got != c.changes {
			t.Errorf("a table of %d days changes to %d: %t, want %t", c.has, c.want, got, c.changes)
		}
	}
}

// kept is whether a table is transient, and its days of Time Travel.
func kept(t *testing.T, db *sql.DB, name string) string {
	t.Helper()
	return query(t, db, "SELECT IS_TRANSIENT, RETENTION_TIME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = ?", name)
}

func TestWarehouseTablesAreTransient(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"))
	batch := notesDestination(account)
	streaming := batch
	streaming.Streaming = true
	e := newEngine(s, &reports{})
	wantKept := func(when, name, want string) {
		t.Helper()
		if got := kept(t, db, name); got != want {
			t.Errorf("%s: transient and days of %s = %q, want %q", when, name, got, want)
		}
	}
	catchUp(t, e, db, batch)
	wantKept("in batch", "NOTES", "YES 1")
	wantKept("in batch", testNames.OffsetsTable("NOTES"), "YES 0")
	catchUp(t, e, db, streaming)
	wantKept("streaming", "NOTES", "YES 0")
	catchUp(t, e, db, batch)
	wantKept("in batch again", "NOTES", "YES 1")

	// A resync whose table is gone makes it like the copy.
	exec(t, db, "DROP TABLE NOTES")
	const request = "2026-12-02T10:00:00Z"
	r := &reports{}
	e = newEngine(s, r)
	catchUp(t, e, db, withRequest(streaming, request, Scan{}))
	s.poll(s.scanRows()...)
	catchUp(t, e, db, withRequest(streaming, request, Scan{State: v1alpha1.SnapshotRunning, Resyncs: []string{"notes/" + r.resync.Attempt}}))
	wantKept("a copy", testCopyPrefix+r.resync.Attempt, "YES 0")
	exec(t, db, "DROP TABLE IF EXISTS NOTES")
	catchUp(t, e, db, withRequest(batch, request, Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{"notes/" + r.resync.Attempt}}))
	if r.resync.State != v1alpha1.ResyncDone {
		t.Fatalf("resync %+v, want done", r.resync)
	}
	wantKept("made by a resync in batch", "NOTES", "YES 1")
}

func TestAPermanentTableStaysOneInBatch(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	exec(t, db, "CREATE TABLE NOTES (ID NUMBER(38,0)) DATA_RETENTION_TIME_IN_DAYS = 1")
	openSession(t, db, "NOTES")
	if got := kept(t, db, "NOTES"); got != "NO 1" {
		t.Errorf("transient and days = %q, want NO 1", got)
	}
}

func TestOneTablesResyncLeavesAnothersCopy(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table := textTable(t)
	kafka := topicState{exists: true, id: "topic-1", partitions: []partitionState{{end: 10}}}
	session := openSession(t, db, "ITEMS")
	start := func(warehouseTable, request, attempt string) {
		t.Helper()
		workOn(t, session, warehouseTable)
		if err := session.startAttempt(t.Context(), warehouseTable, request, attempt, notesTopic, kafka, kafka.ends()); err != nil {
			t.Fatal(err)
		}
		if err := session.dropOrphanCopies(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := session.CreateTable(t.Context(), session.copyPrefix+attempt, table, true); err != nil {
			t.Fatal(err)
		}
	}
	names := func() string {
		t.Helper()
		return query(t, db, "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND STARTSWITH(TABLE_NAME, '_CHANGEPORT_RESYNC_') ORDER BY RIGHT(TABLE_NAME, 8)")
	}
	if err := session.Record(t.Context(), "ITEMS", onePartition("app.public.items", 7, -1), false); err != nil {
		t.Fatal(err)
	}
	items, notes := copyPrefixOf(snowflake.TableKey("ITEMS")), testCopyPrefix
	start("ITEMS", "first", "AAAAAAAA")
	start("NOTES", "first", "BBBBBBBB")
	start("NOTES", "second", "CCCCCCCC")
	if got, want := names(), items+"AAAAAAAA\n"+notes+"CCCCCCCC"; got != want {
		t.Errorf("after NOTES' second request the copies are\n%s\nwant\n%s", got, want)
	}

	if err := session.forgetUndelivered(t.Context(), testNames, []string{"NOTES"}); err != nil {
		t.Fatal(err)
	}
	if got, want := names(), notes+"CCCCCCCC"; got != want {
		t.Errorf("without ITEMS the copies are\n%s\nwant\n%s", got, want)
	}
	workOn(t, session, "ITEMS")
	live, attempt, err := session.resyncRows(t.Context(), "ITEMS")
	if err != nil || attempt != nil || live == nil || live.Position.only().Next != 7 {
		t.Errorf("ITEMS, added back, has the position %+v and the attempt %+v, %v; want offset 7 and none", live, attempt, err)
	}
	workOn(t, session, "NOTES")
	if _, attempt, err := session.resyncRows(t.Context(), "NOTES"); err != nil || attempt == nil || attempt.attempt() != "CCCCCCCC" {
		t.Errorf("NOTES has the attempt %+v, %v", attempt, err)
	}
}
