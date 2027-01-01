package sink

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/rowcount"
)

// checksRun is the row checks of a destination of the simulated source,
// against the stand-ins of a check, with a clock of the test's.
type checksRun struct {
	*checking
	checks *rowChecks
	stop   func()

	mu          sync.Mutex
	destination Destination
	interval    time.Duration
	at          time.Time
	statuses    []v1alpha1.TableRowCheck
	failing     error
}

// Report implements Reporter: it keeps the statuses written.
func (r *checksRun) Report(_ context.Context, _ string, progress ...Progress) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failing != nil {
		return r.failing
	}
	for _, p := range progress {
		r.statuses = append(r.statuses, *p.RowCheck)
		if t := r.destination.find(p.Table); t != nil {
			r.destination.Tables = slices.Clone(r.destination.Tables)
			r.destination.find(p.Table).RowCheck = p.RowCheck
		}
	}
	return nil
}

func (r *checksRun) set(change func()) {
	r.mu.Lock()
	change()
	r.mu.Unlock()
	signal(r.checks.look)
}

func (r *checksRun) status() v1alpha1.TableRowCheck {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.statuses) == 0 {
		return v1alpha1.TableRowCheck{}
	}
	return r.statuses[len(r.statuses)-1]
}

// prepareChecks is a destination whose table has 95 rows, all landed, that
// yet has to start its checks.
func prepareChecks(t *testing.T) *checksRun {
	t.Helper()
	c := newChecking(t, 95)
	c.account.at = end(t, c.source)
	return &checksRun{checking: c, at: time.Now(), destination: Destination{
		Name: "notes", Source: "app", Tables: []DestinationTable{{Table: notesTable, Warehouse: "NOTES", Copied: true}},
	}}
}

// start starts the checks, as an engine does.
func (r *checksRun) start(t *testing.T) {
	t.Helper()
	latest := func() (Destination, time.Duration) {
		r.mu.Lock()
		defer r.mu.Unlock()
		d := r.destination
		d.Tables = slices.Clone(d.Tables)
		return d, r.interval
	}
	r.checks = newRowChecks(r.checker, latest, r, r.logger)
	r.checks.every, r.checks.retry = 5*time.Millisecond, time.Millisecond
	r.checks.now = func() time.Time {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.at
	}
	r.checks.open = func(context.Context, Destination, string) (warehouse, func(), error) {
		return r.account, func() {}, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.checks.run(ctx)
	}()
	r.stop = func() {
		cancel()
		<-done
	}
	t.Cleanup(r.stop)
}

// land has the destination catch up with the topic's end.
func (r *checksRun) land(t *testing.T) {
	t.Helper()
	r.checks.landed(notesTable, r.account.position(), true)
}

// settled reports whether the checks have nothing to do until something
// lands or time passes.
func (r *checksRun) settled() bool {
	now := r.checks.now()
	r.checks.mu.Lock()
	defer r.checks.mu.Unlock()
	_, due := r.checks.plan.next(now)
	return !due && len(r.checks.plan.compares(now)) == 0 &&
		!slices.ContainsFunc(r.checks.plan.tables, func(p *plannedCheck) bool { return p.stage == countingRows || p.stage == comparing })
}

func startChecks(t *testing.T) *checksRun {
	t.Helper()
	r := prepareChecks(t)
	r.start(t)
	r.land(t)
	return r
}

func soon(t *testing.T, what string, ok func() bool) {
	t.Helper()
	if !comesTrue(ok) {
		t.Fatalf("no %s within a minute", what)
	}
}

// comesTrue is soon for goroutines other than the test's, which may not
// end it.
func comesTrue(ok func() bool) bool {
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		if ok() {
			return true
		}
	}
	return false
}

func TestATableIsCheckedOnceCopiedAndThenDaily(t *testing.T) {
	r := startChecks(t)
	soon(t, "first check", func() bool { return r.status().Result == v1alpha1.RowCheckMatch })
	first := r.status()
	if first.Postgres != 95 || first.Snowflake != 95 || first.Running != "" || first.AttemptedAt == nil {
		t.Errorf("the first check says %+v", first)
	}
	r.set(func() { r.at = r.at.Add(23 * time.Hour) })
	time.Sleep(50 * time.Millisecond)
	if got := r.status(); !got.CheckedAt.Equal(first.CheckedAt) {
		t.Errorf("it was checked again within a day: %+v", got)
	}
	r.set(func() { r.at = r.at.Add(2 * time.Hour) })
	r.land(t)
	soon(t, "check a day later", func() bool {
		got := r.status()
		return got.Running == "" && !got.AttemptedAt.Equal(first.AttemptedAt)
	})
}

func TestAConfirmedDifferenceIsSaidAfterItsCopyIsSaved(t *testing.T) {
	r := prepareChecks(t)
	r.account.lost[12] = true
	// A count that is over before its state is written would skip it.
	r.postgres.after = func() {
		state := map[int]string{1: v1alpha1.RowCheckCounting, 2: v1alpha1.RowCheckConfirming}[r.postgres.begun()]
		if state != "" && !comesTrue(func() bool { return r.status().Running == state }) {
			t.Errorf("the status never said %s", state)
		}
	}
	r.start(t)
	r.land(t)
	soon(t, "difference", func() bool { return r.status().Result != "" })
	r.mu.Lock()
	var said []string
	for _, s := range r.statuses {
		// Snowflake is there already, so waiting for it is seldom seen.
		if s.Running != v1alpha1.RowCheckLanding {
			said = append(said, s.Running+"/"+s.Result+"/"+s.SavedTable)
		}
	}
	r.mu.Unlock()
	want := []string{"Counting//", "Confirming//" + notesCounted, "/Differs/" + notesCounted}
	if said = slices.Compact(said); !slices.Equal(said, want) {
		t.Errorf("the status went through %v, want %v", said, want)
	}
	got := r.status()
	if got.Postgres != 95 || got.Snowflake != 94 || got.FoundAt == nil || !slices.Equal(got.Ranges, []v1alpha1.RowCheckRange{{After: "10", To: "20", Postgres: 10, Snowflake: 9}}) {
		t.Errorf("the difference is %+v", got)
	}

	// An attempt without a result changes nothing of it but why.
	r.set(func() {
		r.postgres.err = noResult{Reason: "The password is wrong."}
		r.at = r.at.Add(25 * time.Hour)
	})
	soon(t, "reason", func() bool { return r.status().NotChecked != "" })
	failed := r.status()
	if failed.NotChecked != "The password is wrong." || failed.Result != got.Result || failed.Snowflake != 94 || len(failed.Ranges) != 1 || !failed.FoundAt.Equal(got.FoundAt) || !failed.CheckedAt.Equal(got.CheckedAt) {
		t.Errorf("a check without a result says %+v", failed)
	}

	// Its copy stays 14 days, whatever the checks since say.
	r.set(func() {
		r.postgres.err = nil
		delete(r.account.lost, 12)
		r.at = r.at.Add(2 * time.Hour)
	})
	r.land(t)
	soon(t, "match", func() bool { return r.status().Result == v1alpha1.RowCheckMatch })
	if got := r.status(); got.SavedTable != notesCounted || got.NotChecked != "" || r.account.saved == nil {
		t.Errorf("after a match, the copy is %+v", got)
	}
	r.set(func() { r.at = r.at.Add(13 * 24 * time.Hour) })
	soon(t, "drop of the copy", func() bool { return r.status().SavedTable == "" })
	if got := r.status(); got.FoundAt != nil || got.Result != v1alpha1.RowCheckMatch {
		t.Errorf("after the copy was dropped, %+v", got)
	}
}

func TestTheCopyOfADifferenceThatStaysIsTheFirst(t *testing.T) {
	r := prepareChecks(t)
	r.account.lost[12] = true
	r.start(t)
	r.land(t)
	soon(t, "difference", func() bool { return r.status().Result == v1alpha1.RowCheckDiffers })
	first := r.status()
	r.set(func() {
		r.account.lost[13] = true
		r.at = r.at.Add(25 * time.Hour)
	})
	r.land(t)
	soon(t, "second difference", func() bool { return r.status().Snowflake == 93 })
	if got := r.status(); len(r.account.saved) != 94 || !got.FoundAt.Equal(first.FoundAt) || got.SavedTable != notesCounted {
		t.Errorf("the copy has %d rows, and the status says %+v", len(r.account.saved), got)
	}
	r.set(func() { r.at = first.FoundAt.Add(keepSaved) })
	soon(t, "drop of the copy", func() bool { return r.status().SavedTable == "" })
	r.set(func() { r.at = r.at.Add(25 * time.Hour) })
	r.land(t)
	soon(t, "check without a copy", func() bool {
		got := r.status()
		return got.Running == "" && got.CheckedAt.After(first.FoundAt.Add(keepSaved))
	})
	if got := r.status(); got.SavedTable != "" || got.Result != v1alpha1.RowCheckDiffers || !got.FoundAt.Equal(first.FoundAt) {
		t.Errorf("a difference found long ago says %+v", got)
	}
	if r.account.saves != 1 {
		t.Errorf("%d copies were saved of one difference", r.account.saves)
	}
}

// One that a check counted again after an older difference's copy was saved,
// but never confirmed, leaves no copy.
func TestADifferenceNeverConfirmedLeavesNoCopy(t *testing.T) {
	r := prepareChecks(t)
	r.account.lost[12] = true
	r.account.saved = []int64{1}
	ago := r.at.Add(-48 * time.Hour)
	r.destination.Tables[0].RowCheck = &v1alpha1.TableRowCheck{Result: v1alpha1.RowCheckMatch, CheckedAt: timeOf(ago), AttemptedAt: timeOf(ago), SavedTable: notesCounted, FoundAt: timeOf(ago)}
	count := 0
	r.postgres.after = func() {
		if count++; count == 1 {
			r.postgres.err = noResult{Reason: "The password is wrong."}
		}
	}
	r.start(t)
	r.land(t)
	soon(t, "drop of the copy", func() bool { got := r.status(); return got.NotChecked != "" && got.SavedTable == "" })
	if got := r.status(); got.Result != v1alpha1.RowCheckMatch || r.account.saves != 1 || r.account.saved != nil {
		t.Errorf("the status says %+v, after %d copies", got, r.account.saves)
	}
}

// What was known or found before a resync is no longer.
func TestAResyncStartsTheChecksAnew(t *testing.T) {
	r := prepareChecks(t)
	r.account.lost[12], r.account.lost[13] = true, true
	r.account.saved = []int64{1}
	checked := r.at.Add(-time.Hour)
	r.destination.Tables[0].RowCheck = &v1alpha1.TableRowCheck{
		Result: v1alpha1.RowCheckDiffers, Known: -2, KnownSince: timeOf(checked), CheckedAt: timeOf(checked), AttemptedAt: timeOf(checked), SavedTable: notesCounted, FoundAt: timeOf(checked),
	}
	r.destination.Tables[0].Resync = &v1alpha1.TableResync{State: v1alpha1.ResyncDone, FinishedAt: timeOf(r.at.Add(-time.Minute))}
	r.start(t)
	r.land(t)
	soon(t, "check", func() bool { got := r.status(); return got.CheckedAt != nil && !got.CheckedAt.Time.Equal(checked) })
	if got := r.status(); got.Result != v1alpha1.RowCheckDiffers || got.Known != 0 || !got.FoundAt.After(checked) || len(r.account.saved) != 93 {
		t.Errorf("after the resync, %+v, and a copy of %d rows", got, len(r.account.saved))
	}
}

func TestARestartedSinkGoesOn(t *testing.T) {
	r := prepareChecks(t)
	began, checked := r.at.Add(-10*time.Minute), r.at.Add(-30*time.Hour)
	r.account.saved = []int64{1}
	r.destination.Tables[0].RowCheck = &v1alpha1.TableRowCheck{
		Result: v1alpha1.RowCheckMatch, CheckedAt: timeOf(checked), AttemptedAt: timeOf(began), Running: v1alpha1.RowCheckConfirming, Percent: 40, SavedTable: notesCounted,
	}
	r.start(t)
	r.land(t)
	// The killed check's copy is of no difference that was confirmed.
	soon(t, "drop of the killed check's copy", func() bool { return r.status().SavedTable == "" && r.status().AttemptedAt != nil })
	if got := r.status(); got.Running != "" || got.Percent != 0 || got.NotChecked != reasonCutShort || got.Result != v1alpha1.RowCheckMatch || r.postgres.begun() != 0 {
		t.Errorf("after a restart, %+v, and Postgres was counted %d times", got, r.postgres.begun())
	}
	r.set(func() { r.at = began.Add(time.Hour) })
	soon(t, "check within the hour", func() bool { return r.status().Running != "" })
	r.land(t)
	soon(t, "result", func() bool { got := r.status(); return got.Running == "" && got.CheckedAt.After(checked) })
}

func TestAStoppedSinkSaysThatItsCheckWasCutShort(t *testing.T) {
	r := prepareChecks(t)
	r.start(t)
	soon(t, "count", func() bool { return r.status().Running != "" })
	r.stop()
	if got := r.status(); got.Running != "" || got.NotChecked != reasonCutShort {
		t.Errorf("a stopped sink left %+v", got)
	}
}

func TestACheckEndsOnceItsTableMayNotBeChecked(t *testing.T) {
	for reason, change := range map[string]func(d *Destination){
		reasonStopped:  func(d *Destination) { d.Tables[0].Stopped = true },
		reasonRefused:  func(d *Destination) { d.Tables[0].CopyOnly = true },
		reasonCopied:   func(d *Destination) { d.Tables[0].Snapshotting = true },
		reasonPaused:   func(d *Destination) { d.Postgres = &SourceDatabase{Paused: true} },
		reasonResynced: func(d *Destination) { d.Requests = map[cdc.Table]string{notesTable: "r1"} },
	} {
		r := prepareChecks(t)
		r.start(t)
		soon(t, "count", func() bool { return r.status().Running != "" && r.postgres.begun() == 1 })
		r.set(func() {
			r.destination.Tables = slices.Clone(r.destination.Tables)
			change(&r.destination)
		})
		soon(t, "end", func() bool { return r.status().Running == "" })
		if got := r.status(); got.NotChecked != reason || got.Result != "" {
			t.Errorf("%s: the status says %+v", reason, got)
		}
		r.set(func() { r.at = r.at.Add(30 * time.Hour) })
		r.land(t)
		time.Sleep(30 * time.Millisecond)
		if got := r.status(); got.Running != "" || got.Result != "" {
			t.Errorf("%s: it was checked all the same: %+v", reason, got)
		}
		r.stop()
	}
}

func TestPartitionsAreNotedWhileATableIsCopied(t *testing.T) {
	r := prepareChecks(t)
	r.destination.Tables[0].Snapshotting, r.destination.Tables[0].Copied = true, false
	before, after := rowcount.Partitions{{ID: 1}, {ID: 2}}, rowcount.Partitions{{ID: 2}}
	r.postgres.partitions = before
	r.start(t)
	soon(t, "digest", func() bool { return r.status().Partitions == before.Note() })
	// A partition with the rows 1 to 5 is dropped before the first check.
	r.set(func() {
		r.postgres.partitions = after
		for id := int64(1); id <= 5; id++ {
			delete(r.source.rows, id)
		}
		r.destination.Tables = slices.Clone(r.destination.Tables)
		r.destination.Tables[0].Snapshotting, r.destination.Tables[0].Copied = false, true
	})
	r.land(t)
	soon(t, "result", func() bool { return r.status().Result != "" })
	if got := r.status(); got.Result != v1alpha1.RowCheckKnown || got.Known != 5 || got.Partitions != after.Note() || r.postgres.described != 1 {
		t.Errorf("the first check says %+v", got)
	}
	soon(t, "drop of the copy", func() bool { return r.status().SavedTable == "" })
}

func TestACheckAskedForHasItsTableCatchUp(t *testing.T) {
	r := prepareChecks(t)
	r.interval = 24 * time.Hour
	r.destination.Tables[0].RowCheck = &v1alpha1.TableRowCheck{Result: v1alpha1.RowCheckMatch, CheckedAt: timeOf(r.at.Add(-time.Minute)), AttemptedAt: timeOf(r.at.Add(-time.Minute))}
	r.postgres.after = func() { r.source.poll(insert(500, "z")) }
	r.start(t)
	r.land(t)
	r.checks.paced(r.at.Add(20 * time.Hour))
	time.Sleep(30 * time.Millisecond)
	if r.checks.hurries(notesTable) || r.postgres.begun() != 0 {
		t.Error("a table nobody asked for is checked")
	}
	r.set(func() { r.destination.CheckRequests = map[cdc.Table]string{notesTable: "2027-01-01T10:00:00Z"} })
	select {
	case <-r.checks.hurried():
	case <-time.After(10 * time.Second):
		t.Fatal("the engine is not asked to catch up")
	}
	if !r.checks.hurries(notesTable) || r.checks.hurries(copiesTable) {
		t.Error("another table than the one asked for is to catch up")
	}
	r.account.at = end(t, r.source)
	r.land(t)
	soon(t, "answer", func() bool {
		got := r.status()
		return got.Running == "" && got.RequestedAt == "2027-01-01T10:00:00Z" && got.Postgres == 96
	})
	if r.checks.hurries(notesTable) {
		t.Error("the table is still to catch up at once")
	}
}

// A table's daily check waits for its next catch-up, a day away for a quiet
// one; asked to check now, it goes on at once, with the count it has.
func TestARunningCheckAnswersARequest(t *testing.T) {
	r := prepareChecks(t)
	yesterday := timeOf(r.at.Add(-23 * time.Hour))
	r.destination.Tables[0].RowCheck = &v1alpha1.TableRowCheck{Result: v1alpha1.RowCheckMatch, CheckedAt: yesterday, AttemptedAt: yesterday}
	r.start(t)
	r.land(t)
	r.set(func() { r.at = r.at.Add(2 * time.Hour) })
	soon(t, "wait for Snowflake", func() bool { return r.status().Running == v1alpha1.RowCheckLanding })
	time.Sleep(30 * time.Millisecond)
	if got := r.status(); got.Running != v1alpha1.RowCheckLanding {
		t.Fatalf("the daily check did not wait: %+v", got)
	}
	r.set(func() { r.destination.CheckRequests = map[cdc.Table]string{notesTable: "r1"} })
	soon(t, "answer", func() bool { got := r.status(); return got.Running == "" && got.CheckedAt.After(yesterday.Time) })
	time.Sleep(30 * time.Millisecond)
	if got := r.status(); got.RequestedAt != "r1" || got.Running != "" || r.postgres.begun() != 1 {
		t.Errorf("after %d counts, the status says %+v", r.postgres.begun(), got)
	}
}

// Every statement needs a session, and a session without a query does not
// run the warehouse.
func TestAQuietDestinationWakesItsWarehouseOnceADay(t *testing.T) {
	r := startChecks(t)
	soon(t, "first check", func() bool { return r.status().Result == v1alpha1.RowCheckMatch })
	open := r.checks.open
	var opened []time.Time
	r.set(func() {
		r.checks.open = func(ctx context.Context, d Destination, table string) (warehouse, func(), error) {
			r.mu.Lock()
			opened = append(opened, r.at)
			r.mu.Unlock()
			return open(ctx, d, table)
		}
	})
	began := r.checks.now()
	for range 74 {
		r.set(func() { r.at = r.at.Add(time.Hour) })
		// A catch-up in batch that finds nothing.
		r.checks.landed(notesTable, r.account.position(), false)
		soon(t, "end of what was due", r.settled)
	}
	r.stop()
	if len(opened) != 3 {
		t.Errorf("in 74 hours from %v on, the checks signed in at %v, want 3 times", began, opened)
	}
}

func TestAStatusThatCannotBeWrittenIsWrittenLater(t *testing.T) {
	r := prepareChecks(t)
	r.failing = errors.New("the API server is away")
	r.start(t)
	r.land(t)
	soon(t, "check", func() bool {
		r.checks.mu.Lock()
		defer r.checks.mu.Unlock()
		p := r.checks.plan.find(notesTable)
		return p != nil && p.check.Result != "" && p.stage == idleCheck
	})
	r.set(func() { r.failing = nil })
	soon(t, "status", func() bool { return r.status().Result == v1alpha1.RowCheckMatch })
}

func TestSnowflakeFailingForNowDoesNotWasteACount(t *testing.T) {
	r := prepareChecks(t)
	r.start(t)
	open, failures := r.checks.open, 0
	r.checks.open = func(ctx context.Context, d Destination, table string) (warehouse, func(), error) {
		if failures++; failures < attempts {
			return nil, nil, errors.New("connection reset")
		}
		return open(ctx, d, table)
	}
	r.land(t)
	soon(t, "match", func() bool { return r.status().Result == v1alpha1.RowCheckMatch })
	if r.postgres.begun() != 1 {
		t.Errorf("Postgres was counted %d times", r.postgres.begun())
	}
}

// etcd takes objects of up to 1.5 MB, and every reader of the destination
// loads its status.
func TestTheStatusOf200TablesStaysSmall(t *testing.T) {
	var status v1alpha1.SnowflakeDestinationStatus
	at := timeOf(time.Now())
	key := "0190a5c1-7c1e-7d3a-9d55-0123456789ab"
	for range 200 {
		check := &v1alpha1.TableRowCheck{
			Result: v1alpha1.RowCheckDiffers, Postgres: 1 << 40, Snowflake: 1 << 40, CheckedAt: at, MatchedAt: at, FoundAt: at, KnownSince: at, AttemptedAt: at, Known: 1 << 40,
			SavedTable: notesCounted + notesCounted + notesCounted, Partitions: rowcount.Partitions{{ID: 1 << 32}}.Note(), NotChecked: reasonCutShort, RequestedAt: "2027-01-01T10:00:00Z",
		}
		for range v1alpha1.MaxRowCheckRanges {
			check.Ranges = append(check.Ranges, v1alpha1.RowCheckRange{After: key, To: key, Postgres: 1 << 40, Snowflake: 1 << 40})
		}
		status.Tables = append(status.Tables, v1alpha1.DestinationTableStatus{Schema: "public", Name: "orders", WarehouseTable: "ORDERS", State: v1alpha1.TableMerging, RowCheck: check})
	}
	data, err := json.Marshal(status)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) > 500_000 {
		t.Errorf("the status takes %d bytes", len(data))
	}
}

// The status names a copy before it is made, so that one is never forgotten,
// whatever ends the check after it.
func TestACheckCutShortAfterItsCopyLeavesNone(t *testing.T) {
	r := prepareChecks(t)
	r.account.lost[12] = true
	named := ""
	r.account.copying = func() { named = r.status().SavedTable }
	r.account.counted = func(n int) {
		if n == 2 {
			r.set(func() { r.destination.Postgres = &SourceDatabase{Paused: true} })
			if !comesTrue(func() bool {
				r.checks.mu.Lock()
				defer r.checks.mu.Unlock()
				return !r.checks.plan.find(notesTable).checkable
			}) {
				t.Error("the check does not end")
			}
		}
	}
	r.start(t)
	r.land(t)
	soon(t, "end", func() bool { got := r.status(); return got.NotChecked == reasonPaused && got.SavedTable == "" })
	r.stop()
	if named != notesCounted || r.account.saves != 1 || r.account.saved != nil {
		t.Errorf("the status named the copy %q when it was made, and %d rows are left of %d copies", named, len(r.account.saved), r.account.saves)
	}
}

// A copy the status cannot name is not made, and the count is not wasted.
func TestACopyThatCannotBeNamedIsNotMade(t *testing.T) {
	r := prepareChecks(t)
	r.account.lost[12] = true
	tries := 0
	r.account.counted = func(int) {
		if tries++; tries == 1 {
			r.set(func() { r.failing = errors.New("the API server is away") })
			return
		}
		r.set(func() { r.failing = nil })
	}
	r.start(t)
	r.land(t)
	soon(t, "difference", func() bool { return r.status().Result == v1alpha1.RowCheckDiffers })
	if got := r.status(); got.SavedTable != notesCounted || r.account.saves != 1 || r.postgres.begun() != 2 {
		t.Errorf("after %d copies and %d counts, the status says %+v", r.account.saves, r.postgres.begun(), got)
	}
}

// At a day's pace the next catch-up is a day away, and a loss found at one
// is told the same day.
func TestADifferenceIsCountedAgainAtOnce(t *testing.T) {
	r := prepareChecks(t)
	r.interval = 24 * time.Hour
	r.account.lost[12] = true
	count := 0
	r.postgres.after = func() {
		if count++; count == 2 {
			r.source.poll(insert(500, "z"))
		}
	}
	r.start(t)
	r.land(t)
	select {
	case <-r.checks.hurried():
	case <-time.After(10 * time.Second):
		t.Fatal("the engine is not asked to catch up")
	}
	if !r.checks.hurries(notesTable) {
		t.Error("the table that differs is not to catch up")
	}
	r.account.at = end(t, r.source)
	r.land(t)
	soon(t, "difference", func() bool { return r.status().Result == v1alpha1.RowCheckDiffers })
}
