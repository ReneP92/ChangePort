package sink

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/rowcount"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// notesCounted is the saved copy of the warehouse table NOTES.
var notesCounted = snowflake.CountedTable("NOTES")

// countNotes returns the rows of NOTES and its next offset.
func countNotes(t *testing.T, session *Session) (rows, next int64) {
	t.Helper()
	rows, at, err := session.countRows(t.Context(), "NOTES")
	if err != nil {
		t.Fatal(err)
	}
	return rows, at.only().Next
}

func TestARowCountBelongsToItsPosition(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table := textTable(t)
	merging, counting := openSession(t, db, "NOTES"), openSession(t, db, "NOTES")
	// Every batch adds as many rows as its number, and its position is the
	// batches before it.
	batch := func(n int64) {
		var changes []Change
		for i := range n {
			changes = append(changes, textChange(n*1000+i, n*1000+i, OpCreate, "a"))
		}
		mergeRows(t, merging, "NOTES", table, fold(t, table, changes), n)
	}
	batch(1)
	counted := make(chan struct{})
	merged := make(chan struct{})
	go func() {
		defer close(merged)
		for n := int64(2); ; n++ {
			select {
			case <-counted:
				return
			default:
				batch(n)
			}
		}
	}()
	positions := map[int64]bool{}
	for count := 0; count < 30 || len(positions) < 8; count++ {
		rows, next := countNotes(t, counting)
		if want := next * (next + 1) / 2; rows != want {
			t.Errorf("%d rows at position %d, want %d", rows, next, want)
		}
		positions[next] = true
	}
	close(counted)
	<-merged
}

func TestDeletedRowsDoNotCount(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	session := openSession(t, db, "NOTES")
	mergeRows(t, session, "NOTES", textTable(t), fold(t, textTable(t), []Change{
		textChange(0, 1, OpCreate, "a"), textChange(1, 2, OpCreate, "b"), textChange(2, 3, OpCreate, "c"), textChange(3, 2, OpDelete, nil),
	}), 4)
	exec(t, db, "INSERT INTO NOTES (ID, "+columnDeleted+", "+columnOffset+", "+columnChangedAt+", "+columnSyncedAt+") SELECT 9, FALSE, 0, "+columnChangedAt+", "+columnSyncedAt+" FROM NOTES LIMIT 1")
	if rows, next := countNotes(t, session); rows != 3 || next != 4 {
		t.Errorf("counted %d rows at %d, want 3 at 4", rows, next)
	}
	// A table without any row still has its position.
	exec(t, db, "DELETE FROM NOTES")
	if rows, next := countNotes(t, session); rows != 0 || next != 4 {
		t.Errorf("counted %d rows at %d, want 0 at 4", rows, next)
	}
	workOn(t, session, "OTHERS")
	exec(t, db, "CREATE TABLE OTHERS LIKE NOTES")
	if _, _, err := session.countRows(t.Context(), "OTHERS"); err == nil {
		t.Error("counting a table without a position does not fail")
	}
}

func TestRangesAddUpToTheCount(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	session := openSession(t, db, "NOTES")
	if err := session.Record(t.Context(), "NOTES", onePartition(notesTopic, 7, -1), false); err != nil {
		t.Fatal(err)
	}
	exec(t, db, `CREATE TABLE NOTES (ID NUMBER(19,0), PRICE NUMBER(12,3), UID TEXT, DAY DATE, FREE TEXT, `+columnDeleted+` BOOLEAN)`)
	exec(t, db, `INSERT INTO NOTES SELECT SEQ4() - 500, (SEQ4() - 500) / 8, LOWER(TO_CHAR(SEQ4(), 'FM0XXXXXXX')) || '-0000-0000-0000-000000000000',
  DATEADD(DAY, SEQ4(), '2024-01-01'), SEQ4(), IFF(MOD(SEQ4(), 10) = 0, TRUE, NULL) FROM TABLE(GENERATOR(ROWCOUNT => 1000))`)
	exec(t, db, `INSERT INTO NOTES SELECT 9223372036854775807, 999999999.999, 'ffffffff-ffff-ffff-ffff-ffffffffffff', '9999-12-31', 'x', FALSE`)
	total, _ := countNotes(t, session)
	if total != 901 {
		t.Fatalf("counted %d rows, want 901", total)
	}
	for _, c := range []struct {
		column, kind string
		bounds       []string
		want         []int64
	}{
		{"ID", "int8", []string{"-500", "-1", "99", "9223372036854775806"}, []int64{0, 450, 90, 360, 1}},
		{"PRICE", "numeric", []string{"-62.500", "-0.125", "12.375", "999999999.998"}, []int64{0, 450, 90, 360, 1}},
		{"UID", "uuid", []string{"00000000-0000-0000-0000-000000000000", "000001f3-0000-0000-0000-000000000000", "00000257-0000-0000-0000-000000000000"}, []int64{0, 450, 90, 361}},
		{"DAY", "date", []string{"2024-01-01", "2025-05-14", "2025-08-22", "infinity"}, []int64{0, 450, 90, 361, 0}},
	} {
		column, ok, err := session.rangedColumn(t.Context(), "NOTES", []rowcount.KeyColumn{{Name: strings.ToLower(c.column), Type: c.kind}})
		if err != nil || !ok {
			t.Errorf("%s has no ranges: %v", c.column, err)
			continue
		}
		var ranges []keyRange
		after := ""
		for _, bound := range append(slices.Clone(c.bounds), "") {
			ranges = append(ranges, keyRange{After: after, To: bound})
			after = bound
		}
		rows, at, err := session.countRanges(t.Context(), "NOTES", column, ranges)
		if err != nil {
			t.Errorf("%s: %v", c.column, err)
			continue
		}
		if !slices.Equal(rows, c.want) || at.only().Next != 7 {
			t.Errorf("%s: the ranges have %v rows at %d, want %v at 7", c.column, rows, at.only().Next, c.want)
		}
	}
	// Texts sort otherwise in Postgres, which may also hold a numeric that
	// landed as its text, and a key of two columns has no ranges of one.
	id := rowcount.KeyColumn{Name: "id", Type: "int8"}
	for _, key := range [][]rowcount.KeyColumn{{{Name: "free", Type: "text"}}, {{Name: "free", Type: "numeric"}}, {id, {Name: "day", Type: "date"}}, {{Name: "gone", Type: "int8"}}} {
		if _, ok, err := session.rangedColumn(t.Context(), "NOTES", key); ok || err != nil {
			t.Errorf("the key %v has ranges, %v", key, err)
		}
	}
}

func TestPoliciesThatHideRowsAreNamed(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	session := openSession(t, db, "NOTES")
	mergeRows(t, session, "NOTES", textTable(t), fold(t, textTable(t), []Change{textChange(0, 1, OpCreate, "a")}), 1)
	exec(t, db, "CREATE ROW ACCESS POLICY TENANTS AS (ID NUMBER) RETURNS BOOLEAN -> ID > 5")
	exec(t, db, "CREATE MASKING POLICY UNMARKED AS (D BOOLEAN) RETURNS BOOLEAN -> FALSE")
	exec(t, db, "CREATE MASKING POLICY SECRET AS (N TEXT) RETURNS TEXT -> '***'")
	exec(t, db, "CREATE MASKING POLICY HIDDEN AS (N NUMBER) RETURNS NUMBER -> 0")
	check := func(step, want string, columns ...string) {
		t.Helper()
		if got, err := session.hidesRows(t.Context(), "NOTES", columns...); err != nil || got != want {
			t.Errorf("%s: hidden by %q, %v, want %q", step, got, err, want)
		}
	}
	check("without policies", "")
	exec(t, db, "ALTER TABLE NOTES MODIFY COLUMN NOTE SET MASKING POLICY SECRET")
	check("a masked value", "")
	exec(t, db, "ALTER TABLE NOTES MODIFY COLUMN ID SET MASKING POLICY HIDDEN")
	check("a masked key", "")
	check("a masked key of ranges", "HIDDEN", "ID")
	exec(t, db, "ALTER TABLE NOTES MODIFY COLUMN "+columnDeleted+" SET MASKING POLICY UNMARKED")
	check("a masked mark", "UNMARKED")
	exec(t, db, "ALTER TABLE NOTES MODIFY COLUMN "+columnDeleted+" UNSET MASKING POLICY")
	exec(t, db, "ALTER TABLE NOTES MODIFY COLUMN ID UNSET MASKING POLICY")
	exec(t, db, "ALTER TABLE NOTES ADD ROW ACCESS POLICY TENANTS ON (ID)")
	check("a row access policy", "TENANTS")
}

func TestTheSavedCopyKeepsWhatWasCounted(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
	d := notesDestination(account)
	catchUp(t, newEngine(s, &reports{}), db, d)
	exec(t, db, "DELETE FROM NOTES WHERE ID = 2")
	session := openSession(t, db, "NOTES")
	save := func() {
		t.Helper()
		if err := session.saveCounted(t.Context(), "NOTES"); err != nil {
			t.Fatal(err)
		}
	}
	saved := func() string {
		t.Helper()
		return query(t, db, "SELECT ID, NOTE FROM "+snowflake.Identifier(notesCounted)+" ORDER BY ID")
	}
	exec(t, db, "CREATE TABLE "+snowflake.Identifier(notesCounted)+" (X NUMBER)")
	save()
	if got := query(t, db, "SELECT IS_TRANSIENT, RETENTION_TIME, COMMENT LIKE '%counted%' FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = ?", notesCounted); got != "YES 0 true" {
		t.Errorf("the copy is transient, of a retention, and explained: %s, want YES 0 true", got)
	}

	const request = "2026-12-02T10:00:00Z"
	r := &reports{}
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
	s.poll(s.scanRows()...)
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{"notes/" + r.resync.Attempt}}))
	if got, want := landed(t, db), "1 a\n2 b\n3 c"; got != want || r.resync.State != v1alpha1.ResyncDone {
		t.Errorf("resync %+v, the table holds\n%s\nwant\n%s", r.resync, got, want)
	}
	if got, want := saved(), "1 a\n3 c"; got != want {
		t.Errorf("after the resync the copy holds\n%s\nwant\n%s", got, want)
	}

	save()
	if got, want := saved(), "1 a\n2 b\n3 c"; got != want {
		t.Errorf("saved again, the copy holds\n%s\nwant\n%s", got, want)
	}
	for range 2 {
		if err := session.dropCounted(t.Context(), "NOTES"); err != nil {
			t.Fatal(err)
		}
	}
	if exists, err := session.exists(t.Context(), notesCounted); err != nil || exists {
		t.Errorf("the dropped copy exists: %t, %v", exists, err)
	}
}

func TestATableTakenOutLosesItsSavedCopy(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	table := textTable(t)
	session := openSession(t, db, "ITEMS")
	for _, name := range []string{"ITEMS", "NOTES"} {
		mergeRows(t, session, name, table, fold(t, table, []Change{textChange(0, 1, OpCreate, "a")}), 1)
		if err := session.saveCounted(t.Context(), name); err != nil {
			t.Fatal(err)
		}
		if err := session.dropOrphanCopies(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	saved := func() string {
		t.Helper()
		return query(t, db, "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND STARTSWITH(TABLE_NAME, '_CHANGEPORT_COUNTED_') ORDER BY TABLE_NAME = ?", notesCounted)
	}
	if got, want := saved(), snowflake.CountedTable("ITEMS")+"\n"+notesCounted; got != want {
		t.Errorf("the saved copies are\n%s\nwant\n%s", got, want)
	}
	if err := session.forgetUndelivered(t.Context(), testNames, []string{"NOTES"}); err != nil {
		t.Fatal(err)
	}
	if got := saved(); got != notesCounted {
		t.Errorf("without ITEMS the saved copies are\n%s\nwant\n%s", got, notesCounted)
	}
}

func TestNothingLandsWhileTheTableIsHeld(t *testing.T) {
	t.Parallel()
	const request = "2026-12-02T10:00:00Z"
	for _, streaming := range []bool{false, true} {
		for _, c := range []struct {
			name, want string
			write      func(s *source, d Destination, resync string) Destination
		}{
			{"a batch", "1 a\n2 b\n3 c", func(s *source, d Destination, _ string) Destination {
				s.poll(insert(3, "c"))
				return d
			}},
			{"a truncate", "1 deleted\n2 deleted", func(s *source, d Destination, _ string) Destination {
				s.poll(truncate())
				return d
			}},
			{"a replace", "1 a\n2 b", func(s *source, d Destination, resync string) Destination {
				s.poll(s.scanRows()...)
				return withRequest(d, request, Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{resync}})
			}},
		} {
			t.Run(fmt.Sprintf("%s, streaming %t", c.name, streaming), func(t *testing.T) {
				t.Parallel()
				db, account := testAccount(t)
				s := newSource(t)
				s.poll(insert(1, "a"), insert(2, "b"))
				d := notesDestination(account)
				r := &reports{}
				catchUp(t, newEngine(s, r), db, d)
				resync := ""
				if c.name == "a replace" {
					// What the replace puts right.
					exec(t, db, "UPDATE NOTES SET NOTE = 'by hand' WHERE ID = 1")
					catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
					resync = "notes/" + r.resync.Attempt
				}
				before := landed(t, db)

				d = c.write(s, d, resync)
				d.Streaming = streaming
				e := newEngine(s, r)
				release := e.holdTable(d, "NOTES")
				if streaming {
					runEngine(t, e, d)
				} else {
					done := make(chan struct{})
					go func() {
						defer close(done)
						_ = e.CatchUp(t.Context(), db, d)
					}()
					defer func() { <-done }()
				}
				time.Sleep(15 * time.Second)
				if got := landed(t, db); got != before {
					t.Errorf("while the table is held it holds\n%s\nwant\n%s", got, before)
				}
				release()
				eventually(t, c.name, func() bool { return landed(t, db) == c.want })
			})
		}
	}
}
