package sink

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// scanRows are the reads a snapshot of the source's table makes of its rows
// as they are.
func (s *source) scanRows() []change {
	var reads []change
	for _, id := range slices.Sorted(maps.Keys(s.rows)) {
		reads = append(reads, read(id, *s.rows[id]))
	}
	return reads
}

func exec(t *testing.T, db *sql.DB, statement string) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

// withRequest is the destination with a resync request of its table, whose
// source's snapshot is as scan says.
func withRequest(d Destination, request string, scan Scan) Destination {
	d.Requests = map[cdc.Table]string{notesTable: request}
	d.Tables = []DestinationTable{{Table: notesTable, Warehouse: "NOTES", Scan: scan}}
	return d
}

// testCopyPrefix starts the names of the copies of the warehouse table NOTES.
var testCopyPrefix = copyPrefixOf(snowflake.TableKey("NOTES"))

// copies counts the copies of the warehouse table.
func copies(t *testing.T, db *sql.DB) string {
	t.Helper()
	return query(t, db, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND STARTSWITH(TABLE_NAME, ?)", testCopyPrefix)
}

func TestAResyncReplacesTheTableWithTheSourcesRows(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
	s.poll(insert(4, "d"), insert(5, "e"))
	d := notesDestination(account)
	catchUp(t, newEngine(s, &reports{}), db, d)
	// Rows the customer changed by hand, and one the source deletes.
	exec(t, db, "UPDATE NOTES SET NOTE = 'by hand' WHERE ID = 1")
	exec(t, db, "DELETE FROM NOTES WHERE ID = 2")
	s.poll(remove(3))
	catchUp(t, newEngine(s, &reports{}), db, d)

	const request = "2026-12-02T10:00:00Z"
	r := &reports{}
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
	if r.resync == nil || r.resync.State != v1alpha1.ResyncCopying || r.resync.RequestedAt != request || r.resync.Attempt == "" {
		t.Fatalf("resync %+v, want copying", r.resync)
	}
	key := "notes/" + r.resync.Attempt
	if r.resync.Message != "Waiting for the source to copy the table again." {
		t.Errorf("message %q", r.resync.Message)
	}

	// The source copies its table again, which changes meanwhile.
	s.poll(update(4, "d2"))
	reads := s.scanRows()
	s.poll(reads[:2]...)
	s.poll(insert(6, "f"))
	s.poll(reads[2:]...)
	s.poll(remove(5))
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{State: v1alpha1.SnapshotRunning, Resyncs: []string{key}}))
	// The warehouse table merges on meanwhile, keeping what it had, such
	// as its deleted row, until the copy replaces its rows.
	if got := landed(t, db); !strings.Contains(got, "3 deleted") || !strings.Contains(got, "6 f") {
		t.Errorf("while copying, the warehouse table holds\n%s", got)
	}
	if r.resync.State != v1alpha1.ResyncCopying {
		t.Errorf("while the scan runs, resync %+v", r.resync)
	}

	// Done, two sinks at once replace the rows once.
	done := withRequest(d, request, Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{key}})
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			if err := newEngine(s, r).CatchUp(t.Context(), db, done); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	// Rows deleted before the resync are gone, those deleted since marked.
	if got, want := landed(t, db), "1 a\n2 b\n4 d2\n5 deleted\n6 f"; got != want {
		t.Errorf("the resynced table holds\n%s\nwant\n%s", got, want)
	}
	if r.resync.State != v1alpha1.ResyncDone || r.resync.RequestedAt != request || r.resync.FinishedAt == nil {
		t.Errorf("resync %+v, want done", r.resync)
	}
	if got := copies(t, db); got != "0" {
		t.Errorf("%s copies left", got)
	}

	// Done, the request starts nothing more, and changes land on.
	s.poll(insert(7, "g"))
	catchUp(t, newEngine(s, r), db, done)
	if got := landed(t, db); !strings.HasSuffix(got, "6 f\n7 g") || r.resync.State != v1alpha1.ResyncDone || copies(t, db) != "0" {
		t.Errorf("after the resync, resync %+v and the table holds\n%s", r.resync, got)
	}
}

// A sink thought dead, still merging a batch from before the resync, brings
// back no row the copy left out: the resync acts as a truncate where it
// started.
func TestASinkStillMergingAnOldBatchBringsBackNoRow(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
	s.poll(remove(3))
	d := notesDestination(account)

	stale := newEngine(s, &reports{})
	loaded, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	stale.step = func(name string) error {
		switch name {
		case "loaded":
			once.Do(func() {
				close(loaded)
				<-release
			})
		case "merged":
			return errors.New("killed")
		}
		return nil
	}
	finished := make(chan error, 1)
	go func() { finished <- stale.CatchUp(t.Context(), db, d) }()
	<-loaded

	const request = "2026-12-02T10:00:00Z"
	r := &reports{}
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
	key := "notes/" + r.resync.Attempt
	s.poll(s.scanRows()...)
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{key}}))
	if r.resync.State != v1alpha1.ResyncDone {
		t.Fatalf("resync %+v", r.resync)
	}
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if got, want := landed(t, db), "1 a\n2 b"; got != want {
		t.Errorf("after the old batch, the table holds\n%s\nwant\n%s", got, want)
	}
}

// Debezium drops a chunk's row whose key changes in its window, and an
// update that leaves a large value alone carries none of it: the replace
// keeps the warehouse table's value.
func TestAResyncKeepsTheLargeValuesItsCopyNeverSaw(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"), insert(2, "b"))
	d := notesDestination(account)
	catchUp(t, newEngine(s, &reports{}), db, d)

	const request = "2026-12-02T10:00:00Z"
	r := &reports{}
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
	key := "notes/" + r.resync.Attempt
	s.poll(read(1, "a"))
	s.poll(update(2, placeholder))
	s.rows[2] = new("b")
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{key}}))
	if got, want := landed(t, db), "1 a\n2 b"; got != want || r.resync.State != v1alpha1.ResyncDone {
		t.Errorf("resync %+v, the table holds\n%s\nwant\n%s", r.resync, got, want)
	}
}

// A scan that failed fails the resync once, until the next request.
func TestAFailedScanFailsTheResyncUntilTheNextRequest(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"))
	d := notesDestination(account)
	catchUp(t, newEngine(s, &reports{}), db, d)

	r := &reports{}
	catchUp(t, newEngine(s, r), db, withRequest(d, "first", Scan{}))
	attempt := r.resync.Attempt
	failed := Scan{State: v1alpha1.SnapshotFailed, Resyncs: []string{"notes/" + attempt}, Message: "The table has no primary key, which the snapshot copies by."}
	for range 2 {
		catchUp(t, newEngine(s, r), db, withRequest(d, "first", failed))
		if r.resync.State != v1alpha1.ResyncFailed || r.resync.Attempt != attempt ||
			r.resync.Message != "The source could not copy the table again: The table has no primary key, which the snapshot copies by." {
			t.Errorf("resync %+v, want the attempt failed", r.resync)
		}
	}
	catchUp(t, newEngine(s, r), db, withRequest(d, "second", Scan{}))
	if r.resync.State != v1alpha1.ResyncCopying || r.resync.Attempt == attempt || r.resync.RequestedAt != "second" {
		t.Errorf("resync %+v, want a new attempt", r.resync)
	}
	if got := landed(t, db); got != "1 a" {
		t.Errorf("the table holds\n%s", got)
	}
}

func TestATableWhoseTopicLostItsFirstCopyStartsInPlace(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"))
	s.poll(insert(2, "b"))
	s.dropFirst(2)
	d := notesDestination(account)

	r := &reports{}
	catchUp(t, newEngine(s, r), db, d)
	if r.resync == nil || r.resync.RequestedAt != v1alpha1.ResyncStart || r.resync.State != v1alpha1.ResyncCopying || !strings.HasPrefix(r.resync.Attempt, "start-") {
		t.Fatalf("resync %+v, want the table starting in place", r.resync)
	}
	key := "notes/" + r.resync.Attempt
	s.poll(s.scanRows()...)
	d.Tables[0].Scan = Scan{State: v1alpha1.SnapshotRunning, Resyncs: []string{key}}
	catchUp(t, newEngine(s, r), db, d)
	if got := landed(t, db); got != "1 a\n2 b" || r.latest().State != v1alpha1.TableLoading {
		t.Errorf("%s while copying, the table holds\n%s", r.latest().State, got)
	}
	d.Tables[0].Scan.State = v1alpha1.SnapshotDone
	catchUp(t, newEngine(s, r), db, d)
	catchUp(t, newEngine(s, r), db, d)
	if r.resync.State != v1alpha1.ResyncDone || r.latest().State != v1alpha1.TableMerging {
		t.Errorf("resync %+v, table %s; want done and merging", r.resync, r.latest().State)
	}
}

// A table whose topic lost its first copy, whose warehouse table exists,
// as one taken over from an earlier destination, resyncs into a copy, as
// the table may hold rows Postgres no longer has.
func TestATakenOverTableWhoseTopicLostItsFirstCopyResyncs(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	session := openSession(t, db, "NOTES")
	table := textTable(t)
	mergeRows(t, session, "NOTES", table, fold(t, table, []Change{textChange(0, 9, OpCreate, "gone")}), 1)
	exec(t, db, "DELETE FROM "+offsetsOf("NOTES")+" WHERE TABLE_NAME = 'NOTES'")
	s := newSource(t)
	s.poll(insert(1, "a"))
	s.poll(insert(2, "b"))
	s.dropFirst(2)
	d := notesDestination(account)

	r := &reports{}
	catchUp(t, newEngine(s, r), db, d)
	if r.resync == nil || r.resync.RequestedAt != v1alpha1.ResyncStart || r.resync.State != v1alpha1.ResyncCopying || strings.HasPrefix(r.resync.Attempt, "start-") {
		t.Fatalf("resync %+v, want a copy", r.resync)
	}
	if last := r.latest(); last.State != v1alpha1.TablePending || !strings.Contains(last.Message, "A resync copies the table anew") {
		t.Errorf("the table %+v", last)
	}
	key := "notes/" + r.resync.Attempt
	s.poll(s.scanRows()...)
	d.Tables[0].Scan = Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{key}}
	catchUp(t, newEngine(s, r), db, d)
	if got := landed(t, db); got != "1 a\n2 b" || r.resync.State != v1alpha1.ResyncDone {
		t.Errorf("resync %+v, the table holds\n%s", r.resync, got)
	}
}

// A warehouse table takes its copy's columns before the replace: a type it
// cannot widen to, a new key, and Changeport's comments of the copy's
// columns, keeping the customer's columns and comments.
func TestAReplacedTableTakesItsCopysColumns(t *testing.T) {
	t.Parallel()
	db, _ := testAccount(t)
	session := openSession(t, db, "NOTES")
	metadata := ", _CHANGEPORT_DELETED BOOLEAN NOT NULL, _CHANGEPORT_OFFSET NUMBER(38,0) NOT NULL, _CHANGEPORT_CHANGED_AT TIMESTAMP_TZ(6), _CHANGEPORT_SYNCED_AT TIMESTAMP_TZ(6) NOT NULL"
	exec(t, db, "CREATE TABLE NOTES (ID NUMBER(38,0) NOT NULL, AMOUNT NUMBER(10,2), SIZE NUMBER(5,0), BACK TEXT COMMENT "+quoteLiteral(droppedComment)+
		", MINE TEXT COMMENT 'the customer''s'"+metadata+", PRIMARY KEY (ID))")
	exec(t, db, "CREATE TABLE "+testCopyPrefix+"TEST0001 (ID NUMBER(38,0) NOT NULL, K NUMBER(38,0) NOT NULL, AMOUNT TEXT, SIZE NUMBER(10,0), BACK TEXT"+metadata+
		", "+columnUnseen+" ARRAY, PRIMARY KEY (ID, K))")
	copied, found, err := session.shape(t.Context(), testCopyPrefix+"TEST0001")
	if err != nil || !found {
		t.Fatal(found, err)
	}
	if err := session.checkPolicies(t.Context(), "NOTES", copied); err != nil {
		t.Fatal(err)
	}
	if remade, err := session.alignColumns(t.Context(), "NOTES", copied); err != nil || !slices.Equal(remade, []string{"AMOUNT"}) {
		t.Fatal(remade, err)
	}
	live, _, err := session.shape(t.Context(), "NOTES")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(sorted(live.key), []string{"ID", "K"}) || live.columns["AMOUNT"] != "TEXT" || live.columns["SIZE"] != "NUMBER(10,0)" ||
		live.hasColumn(columnUnseen) || !live.hasColumn("MINE") || live.own["MINE"] || len(live.dropped) != 0 || !live.own["BACK"] {
		t.Errorf("the table took %+v", live)
	}
}

// Woken, an engine at a day's pace does its resyncs' work between its
// catch-ups.
func TestAWokenEngineResyncsBetweenItsCatchUps(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"), insert(2, "b"))
	r := &reports{}
	e := newEngine(s, r)
	// The other tests' transactions are the shared test user's too.
	e.keepOthers = true
	var mu sync.Mutex
	d, pace := notesDestination(account), 24*time.Hour
	latest := func() (Destination, time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		return d, pace
	}
	wake := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.Run(ctx, latest, wake)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	eventually(t, "the first catch-up", func() bool { return r.latest().State == v1alpha1.TableMerging })

	// A change waits for the next catch-up; the request does not.
	s.poll(remove(2), insert(3, "c"))
	mu.Lock()
	d = withRequest(d, "2026-12-02T10:00:00Z", Scan{})
	mu.Unlock()
	wake <- struct{}{}
	eventually(t, "the resync's start", func() bool {
		resync := r.latestResync()
		return resync != nil && resync.State == v1alpha1.ResyncCopying
	})
	key := "notes/" + r.latestResync().Attempt
	s.poll(s.scanRows()...)
	mu.Lock()
	d.Tables[0].Scan = Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{key}}
	mu.Unlock()
	wake <- struct{}{}
	eventually(t, "the replace", func() bool {
		resync := r.latestResync()
		return resync != nil && resync.State == v1alpha1.ResyncDone
	})
	if got, want := landed(t, db), "1 a\n3 c"; got != want {
		t.Errorf("the resynced table holds\n%s\nwant\n%s", got, want)
	}

	// Nor does a change wait out the day once the pace is a second.
	s.poll(insert(4, "d"))
	mu.Lock()
	pace = time.Second
	mu.Unlock()
	wake <- struct{}{}
	eventually(t, "a catch-up at the new pace", func() bool { return landed(t, db) == "1 a\n3 c\n4 d" })
}

func (r *reports) latestResync() *v1alpha1.TableResync {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.resync
}

// eventually waits up to a minute for done.
func eventually(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("no %s within a minute", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// A new request while a copy runs starts over, dropping the copy; the copy
// never moves the consumer group's offset, which is the warehouse table's.
func TestANewRequestStartsTheResyncOver(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"), insert(2, "b"))
	d := notesDestination(account)
	catchUp(t, newEngine(s, &reports{}), db, d)

	r := &reports{}
	catchUp(t, newEngine(s, r), db, withRequest(d, "first", Scan{}))
	first := r.resync.Attempt
	s.poll(s.scanRows()...)
	catchUp(t, newEngine(s, r), db, withRequest(d, "first", Scan{State: v1alpha1.SnapshotRunning, Resyncs: []string{"notes/" + first}}))
	if got := copies(t, db); got != "1" {
		t.Fatalf("%s copies, want the first attempt's", got)
	}
	// The warehouse table caught up before the copy, which moved nothing.
	if got, want := committed(t, s), end(t, s); got != want {
		t.Errorf("the group's offset is %d, want %d", got, want)
	}

	catchUp(t, newEngine(s, r), db, withRequest(d, "second", Scan{State: v1alpha1.SnapshotRunning, Resyncs: []string{"notes/" + first}}))
	second := r.resync.Attempt
	if second == first || r.resync.RequestedAt != "second" || r.resync.State != v1alpha1.ResyncCopying {
		t.Fatalf("resync %+v, want a new attempt", r.resync)
	}
	if got := copies(t, db); got != "0" {
		t.Errorf("%s copies, want the first attempt's dropped", got)
	}
	s.poll(s.scanRows()...)
	catchUp(t, newEngine(s, r), db, withRequest(d, "second", Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{"notes/" + second}}))
	if got := landed(t, db); got != "1 a\n2 b" || r.resync.State != v1alpha1.ResyncDone || r.resync.RequestedAt != "second" {
		t.Errorf("resync %+v, the table holds\n%s", r.resync, got)
	}
}

// A sink that read the rows before another finished a request starts it
// no more; and a table that missed changes since its resync was asked for
// fails it, as the copy would have the rows deleted meanwhile.
func TestNoResyncRunsTwiceOrAcrossMissedChanges(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"))
	d := notesDestination(account)
	catchUp(t, newEngine(s, &reports{}), db, d)

	const request = "2026-12-02T10:00:00Z"
	r := &reports{}
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{}))
	s.poll(s.scanRows()...)
	catchUp(t, newEngine(s, r), db, withRequest(d, request, Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{"notes/" + r.resync.Attempt}}))
	if r.resync.State != v1alpha1.ResyncDone {
		t.Fatalf("resync %+v", r.resync)
	}
	session := openSession(t, db, "NOTES")
	if err := session.startAttempt(t.Context(), "NOTES", request, newAttempt(), notesTopic, topicState{exists: true, id: "topic", partitions: []partitionState{{end: 9}}}, []int64{9}); err != nil {
		t.Fatal(err)
	}
	if _, attempt, err := session.resyncRows(t.Context(), "NOTES"); err != nil || attempt != nil {
		t.Errorf("a finished request started again: %+v, %v", attempt, err)
	}

	// Asked for, then the source stopped syncing the table.
	const before = "2026-12-03T10:00:00Z"
	catchUp(t, newEngine(s, r), db, withRequest(d, before, Scan{}))
	missed := withRequest(d, before, Scan{})
	missed.Tables[0].CopyOnly, missed.Tables[0].MissedChangesSince = true, time.Date(2026, 12, 3, 11, 0, 0, 0, time.UTC)
	catchUp(t, newEngine(s, r), db, missed)
	if r.resync.State != v1alpha1.ResyncFailed || !strings.Contains(r.resync.Message, "stopped syncing the table while the resync ran") {
		t.Errorf("resync %+v, want it failed", r.resync)
	}
	// One asked for before it missed changes does not start; one since does.
	missed.Requests = map[cdc.Table]string{notesTable: "2026-12-03T10:30:00Z"}
	catchUp(t, newEngine(s, r), db, missed)
	if r.resync.RequestedAt != before {
		t.Errorf("a request from before the table missed changes started: %+v", r.resync)
	}
	missed.Requests = map[cdc.Table]string{notesTable: "2026-12-03T12:00:00Z"}
	catchUp(t, newEngine(s, r), db, missed)
	if r.resync.State != v1alpha1.ResyncCopying || r.resync.RequestedAt != "2026-12-03T12:00:00Z" {
		t.Errorf("resync %+v, want the later request copying", r.resync)
	}
}
