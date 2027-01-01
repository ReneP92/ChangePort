package sink

import (
	"testing"
	"time"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// countingEngine is an engine whose checks count the simulated source.
func countingEngine(s *source, r Reporter) (*Engine, *counting) {
	e, postgres := newEngine(s, r), &counting{source: s}
	e.Checker = &cdc.Checker{}
	e.checker = &checker{kafka: s.kafka(), decoder: e.Decoder, postgres: postgres, hold: e.holdTable, logger: e.logger()}
	return e, postgres
}

func TestAFirstCopyIsCounted(t *testing.T) {
	t.Parallel()
	for _, streaming := range []bool{false, true} {
		t.Run(map[bool]string{false: "batch", true: "streaming"}[streaming], func(t *testing.T) {
			t.Parallel()
			_, account := testAccount(t)
			s := newSource(t)
			r := &reports{}
			e, postgres := countingEngine(s, r)
			d := notesDestination(account)
			d.Streaming, d.Tables[0].Snapshotting = streaming, true
			s.poll(read(1, "a"), read(2, "b"), read(3, "c"), insert(4, "d"), remove(2))
			// Its changes go on while Postgres is counted.
			postgres.after = func() { s.poll(insert(5, "e"), insert(6, "f"), remove(1)) }
			run := runEngine(t, e, d)
			eventually(t, "the copy landing", func() bool { return r.latest().State == v1alpha1.TableLoading })
			if got := r.rowCheck(); got.Running != "" || got.Result != "" {
				t.Errorf("a table that is being copied is checked: %+v", got)
			}
			run.change(func(d *Destination) { d.Tables[0].Snapshotting, d.Tables[0].Copied = false, true })
			eventually(t, "first check", func() bool { return r.rowCheck().Result != "" })
			if got := r.rowCheck(); got.Result != v1alpha1.RowCheckMatch || got.Postgres != 4 || got.Snowflake != 4 {
				t.Errorf("the first check says %+v", got)
			}
		})
	}
}

// At the slowest pace, a check an admin asks for has only its table catch up.
func TestACheckAskedForDoesNotWaitForThePace(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"), insert(2, "b"))
	r := &reports{}
	e, postgres := countingEngine(s, r)
	d := notesDestination(account)
	catchUp(t, e, db, d)
	exec(t, db, "CREATE TRANSIENT TABLE "+snowflake.Identifier(notesCounted)+" CLONE NOTES")

	now := time.Now()
	d.Tables[0].Copied = true
	d.Tables[0].RowCheck = &v1alpha1.TableRowCheck{
		Result: v1alpha1.RowCheckMatch, CheckedAt: timeOf(now), AttemptedAt: timeOf(now), SavedTable: notesCounted, FoundAt: timeOf(now.Add(-keepSaved)),
	}
	postgres.after = func() { s.poll(insert(3, "c")) }
	run := runEngineEvery(t, e, d, 24*time.Hour)
	eventually(t, "drop of the old copy", func() bool { return r.rowCheck().Result != "" && r.rowCheck().SavedTable == "" })
	if got := query(t, db, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = '"+notesCounted+"'"); got != "0" {
		t.Error("the saved copy is there after 14 days")
	}
	eventually(t, "the start's catch-up", func() bool { return r.latest().caughtUp })
	run.change(func(d *Destination) { d.CheckRequests = map[cdc.Table]string{notesTable: "r1"} })
	eventually(t, "answer", func() bool { got := r.rowCheck(); return got.RequestedAt == "r1" && got.Running == "" })
	if got := r.rowCheck(); got.Result != v1alpha1.RowCheckMatch || got.Postgres != 3 || got.Snowflake != 3 {
		t.Errorf("the check says %+v", got)
	}
}
