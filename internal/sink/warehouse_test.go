package sink

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/hamba/avro/v2"

	"github.com/ReneP92/changeport/internal/snowflake"
)

// openSession opens a session of the test account with the destination's
// offsets table.
func openSession(t *testing.T, db *sql.DB) *Session {
	t.Helper()
	session, err := OpenSession(t.Context(), db, testNames)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	if err := session.CreateOffsets(t.Context()); err != nil {
		t.Fatal(err)
	}
	return session
}

// mergeRows creates the warehouse table, if there is none, and loads and
// merges the rows, recording the position.
func mergeRows(t *testing.T, session *Session, warehouseTable string, table *Table, rows []Row, next int64) int64 {
	t.Helper()
	if err := session.CreateTable(t.Context(), warehouseTable, table, false); err != nil {
		t.Fatal(err)
	}
	if err := session.Load(t.Context(), table, rows); err != nil {
		t.Fatal(err)
	}
	merged, err := session.Merge(t.Context(), warehouseTable, table, Position{Topic: "app.public." + warehouseTable, TopicID: "topic-1", Next: next, TruncatedAt: -1}, false)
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

func TestEveryTypeMergesAlikeFromArraysAndFiles(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table, changes := capturedRows(t)
	rows := fold(t, table, changes)
	arrays, files := openSession(t, db), openSession(t, db)
	files.arrayThreshold = 0

	if merged := mergeRows(t, arrays, "ARRAYS", table, rows, 10); merged != int64(len(rows)) {
		t.Errorf("merged %d rows, want %d", merged, len(rows))
	}
	mergeRows(t, files, "FILES", table, rows, 10)

	// Both land every column alike: neither table has a row the other lacks.
	for _, pair := range [][2]string{{"ARRAYS", "FILES"}, {"FILES", "ARRAYS"}} {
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
	if position, ok, err := arrays.Position(t.Context(), "ARRAYS"); err != nil || !ok || position.Next != 10 || position.TopicID != "topic-1" || position.TruncatedAt != -1 {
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
	if position, _, _ := arrays.Position(t.Context(), "ARRAYS"); position.Next != 10 {
		t.Errorf("an earlier batch moved the position to %d", position.Next)
	}
}

func TestUnchangedValuesKeepTheWarehouses(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table, changes := capturedRows(t)
	session := openSession(t, db)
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
	arrays, files := openSession(t, db), openSession(t, db)
	files.arrayThreshold = 0
	mergeRows(t, arrays, "ARRAYS", table, rows, 3)
	mergeRows(t, files, "FILES", table, rows, 3)
	for _, name := range []string{"ARRAYS", "FILES"} {
		got := query(t, db, "SELECT ID, NOTE IS NULL, LENGTH(NOTE), NOTE = ? FROM "+name+" ORDER BY ID", `a "quoted", multi-line`+"\nnote, with \\ and '")
		if want := "1 false 0 false\n2 true <null> <null>\n3 false 41 true\n4 false 2 false\n5 false 4 false"; got != want {
			t.Errorf("%s:\n%s\nwant\n%s", name, got, want)
		}
	}
}

func TestATruncateMarksEveryRowDeleted(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table := textTable(t)
	session := openSession(t, db)
	before := []Change{textChange(0, 1, OpCreate, "a"), textChange(1, 2, OpCreate, "b"), textChange(2, 2, OpDelete, nil)}
	mergeRows(t, session, "NOTES", table, fold(t, table, before), 3)

	at := time.Date(2026, 11, 29, 13, 0, 0, 0, time.UTC)
	marked, err := session.Truncate(t.Context(), "NOTES", 4, at, Position{Topic: "app.public.notes", TopicID: "topic-1", Next: 5, TruncatedAt: -1}, false)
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
	if position, _, _ := session.Position(t.Context(), "NOTES"); position.Next != 5 || position.TruncatedAt != 4 {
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
	if marked, err := session.Truncate(t.Context(), "NOTES", 4, at, Position{Topic: "app.public.notes", TopicID: "topic-1", Next: 5, TruncatedAt: 4}, false); err != nil || marked != 0 {
		t.Errorf("the truncate again marked %d rows, %v", marked, err)
	}
}

func TestThePositionLandsOnlyInATransaction(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	session := openSession(t, db)
	// As when the transaction ended before the position's statement, which
	// then runs alone.
	if _, err := session.conn.ExecContext(t.Context(), positionSQL(session.offsets, write{}), "NOTES", "app.public.notes", "topic-1", 0, 10, -1); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := session.Position(t.Context(), "NOTES"); ok || err != nil {
		t.Errorf("the position landed outside a transaction: %t, %v", ok, err)
	}
	if err := session.Record(t.Context(), "NOTES", Position{Topic: "app.public.notes", TopicID: "topic-1", Next: 10, TruncatedAt: -1}, false); err != nil {
		t.Fatal(err)
	}
	if position, ok, err := session.Position(t.Context(), "NOTES"); !ok || err != nil || position.Next != 10 {
		t.Errorf("in a transaction: %+v, %t, %v", position, ok, err)
	}
}

func TestOlderOffsetsTablesGainTheirColumns(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	// As the checks made it before truncates.
	if _, err := db.ExecContext(t.Context(), "CREATE TABLE "+snowflake.Identifier(testNames.Offsets)+` (
  TABLE_NAME TEXT NOT NULL, TOPIC TEXT NOT NULL, TOPIC_ID TEXT NOT NULL, PARTITION NUMBER(10,0) NOT NULL,
  NEXT_OFFSET NUMBER(38,0) NOT NULL, PRIMARY KEY (TABLE_NAME, PARTITION))`); err != nil {
		t.Fatal(err)
	}
	session := openSession(t, db)
	table := textTable(t)
	mergeRows(t, session, "NOTES", table, fold(t, table, []Change{textChange(0, 1, OpCreate, "a")}), 1)
	if position, ok, err := session.Position(t.Context(), "NOTES"); !ok || err != nil || position.Next != 1 || position.TruncatedAt != -1 {
		t.Errorf("%+v, %t, %v", position, ok, err)
	}
	live, _, err := session.resyncRows(t.Context(), "NOTES")
	if err != nil || live == nil || live.Request != "" || live.ResyncFrom != -1 || live.Failed != "" {
		t.Errorf("the table's resync columns = %+v, %v", live, err)
	}
}
