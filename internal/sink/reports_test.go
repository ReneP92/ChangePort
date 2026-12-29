package sink

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ReneP92/changeport/api/v1alpha1"
)

// writes are the reports written, in order.
type writes struct {
	mu       sync.Mutex
	calls    int
	progress []Progress
}

func (w *writes) Report(_ context.Context, _ string, progress ...Progress) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
	w.progress = append(w.progress, progress...)
	return nil
}

func (w *writes) all() []Progress {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.progress)
}

func merging(table string, merged int64) Progress {
	return Progress{Table: tableNamed(table), State: v1alpha1.TableMerging, Merged: merged, LatestChangeAt: time.Now()}
}

func rowsOf(progress []Progress) int64 {
	var rows int64
	for _, p := range progress {
		rows += p.Merged
	}
	return rows
}

// A streaming table merges every few seconds: its status in Kubernetes adds
// the merges up, rather than being written with each.
func TestReportsArePaced(t *testing.T) {
	report := func(t *testing.T, r *pacedReporter, progress Progress) {
		t.Helper()
		if err := r.Report(t.Context(), "warehouse", progress); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("merges add up", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			written := &writes{}
			r := newPacedReporter(written)
			var last time.Time
			for range 20 {
				progress := merging("orders", 5)
				last = progress.LatestChangeAt
				report(t, r, progress)
				time.Sleep(500 * time.Millisecond)
			}
			synctest.Wait()
			if got := written.all(); len(got) != 1 || got[0].Merged != 5 {
				t.Fatalf("within 10 s it wrote %+v, want the first merge", got)
			}
			time.Sleep(5 * time.Second)
			synctest.Wait()
			got := written.all()
			if len(got) != 2 || rowsOf(got) != 100 || !got[1].LatestChangeAt.Equal(last) {
				t.Errorf("after 15 s it wrote %+v, want one more, 100 rows in all, to the latest change", got)
			}
			time.Sleep(time.Hour)
			synctest.Wait()
			if got := written.all(); len(got) != 2 {
				t.Errorf("with nothing merged it wrote %d times, want 2", len(got))
			}
		})
	})
	t.Run("the tables of a destination share their writes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const tables, minutes = 50, 10
			written := &writes{}
			r := newPacedReporter(written)
			for round := range minutes * 4 {
				for i := range tables {
					report(t, r, merging(fmt.Sprintf("table_%d", i), 1))
					time.Sleep(gatherFor / tables)
				}
				if round == 0 {
					written.calls = 0
				}
			}
			r.close(t.Context(), "warehouse")
			if most := minutes*int(time.Minute/reportEvery) + 1; written.calls > most {
				t.Errorf("50 busy tables wrote the status %d times in %d minutes, want at most %d", written.calls, minutes, most)
			}
			if got := rowsOf(written.all()); got != tables*minutes*4 {
				t.Errorf("wrote %d rows, want %d", got, tables*minutes*4)
			}
		})
	})
	t.Run("a stop is said at once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			written := &writes{}
			r := newPacedReporter(written)
			report(t, r, merging("orders", 5))
			report(t, r, merging("orders", 7))
			report(t, r, Progress{Table: tableNamed("orders"), State: v1alpha1.TableStopped, Message: "No privilege."})
			got := written.all()
			if len(got) != 2 || got[1].State != v1alpha1.TableStopped || got[1].Message != "No privilege." || rowsOf(got) != 12 {
				t.Errorf("wrote %+v, want the stop with the 7 rows before it", got)
			}
			r.close(t.Context(), "warehouse")
		})
	})
	t.Run("tables and resyncs do not wait for each other", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			written := &writes{}
			r := newPacedReporter(written)
			report(t, r, merging("orders", 1))
			report(t, r, merging("customers", 1))
			report(t, r, Progress{Table: tableNamed("orders"), Resync: &v1alpha1.TableResync{State: v1alpha1.ResyncCopying}, resyncOnly: true})
			if got := written.all(); len(got) != 3 {
				t.Errorf("wrote %+v, want both tables and the resync", got)
			}
		})
	})
	t.Run("the end loses none", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			written := &writes{}
			r := newPacedReporter(written)
			report(t, r, merging("orders", 5))
			report(t, r, merging("orders", 7))
			r.close(t.Context(), "warehouse")
			if got := written.all(); rowsOf(got) != 12 {
				t.Errorf("wrote %+v, want 12 rows", got)
			}
		})
	})
	t.Run("a failed write is made up for", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			written := &failingReporter{failures: 1}
			r := newPacedReporter(written)
			if err := r.Report(t.Context(), "warehouse", merging("orders", 5)); err == nil {
				t.Error("the failed write said nothing")
			}
			time.Sleep(reportEvery)
			synctest.Wait()
			if got := written.all(); len(got) != 1 || rowsOf(got) != 5 {
				t.Errorf("wrote %+v, want the 5 rows of the failed write", got)
			}
		})
	})
}

type failingReporter struct {
	writes
	failures int
}

func (r *failingReporter) Report(ctx context.Context, destination string, progress ...Progress) error {
	if r.failures > 0 {
		r.failures--
		return errors.New("the API server does not answer")
	}
	return r.writes.Report(ctx, destination, progress...)
}
