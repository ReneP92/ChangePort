package sink

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"

	"github.com/ReneP92/changeport/internal/cdc"
)

// pacedReporter reports a streaming destination's progress, whose tables
// merge every few seconds: a changed state, message or resync at once, and
// a table's merges added up, at most once each reportEvery, so that the sink
// does not write the destination's status in Kubernetes with every merge.
type pacedReporter struct {
	reporter Reporter

	mu     sync.Mutex
	tables map[cdc.Table]*pacedTable
	closed bool
}

type pacedTable struct {
	destination string
	written     Progress
	writtenAt   time.Time
	// pending is what the table did since it was last written, if waiting.
	pending Progress
	waiting bool
	timer   *time.Timer
}

func newPacedReporter(reporter Reporter) *pacedReporter {
	return &pacedReporter{reporter: reporter, tables: map[cdc.Table]*pacedTable{}}
}

// Report implements Reporter.
func (r *pacedReporter) Report(ctx context.Context, destination string, progress Progress) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if progress.resyncOnly {
		return r.reporter.Report(ctx, destination, progress)
	}
	t, known := r.tables[progress.Table]
	if !known {
		t = &pacedTable{}
		r.tables[progress.Table] = t
	}
	t.destination = destination
	if t.waiting {
		progress.Merged += t.pending.Merged
		if t.pending.LatestChangeAt.After(progress.LatestChangeAt) {
			progress.LatestChangeAt = t.pending.LatestChangeAt
		}
	}
	t.pending, t.waiting = progress, true
	news := !known || progress.State != t.written.State || progress.Message != t.written.Message ||
		!equality.Semantic.DeepEqual(progress.StoppedAt, t.written.StoppedAt)
	if news || r.closed || time.Since(t.writtenAt) >= reportEvery {
		return r.write(ctx, t)
	}
	r.later(ctx, t, reportEvery-time.Since(t.writtenAt))
	return nil
}

// write writes what a table did since it was last written. What cannot be
// written waits for the next time.
func (r *pacedReporter) write(ctx context.Context, t *pacedTable) error {
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	if !t.waiting {
		return nil
	}
	if err := r.reporter.Report(ctx, t.destination, t.pending); err != nil {
		if !r.closed {
			r.later(ctx, t, reportEvery)
		}
		return err
	}
	t.written, t.writtenAt, t.waiting = t.pending, time.Now(), false
	return nil
}

// later writes what a table did after a wait, unless that is planned.
func (r *pacedReporter) later(ctx context.Context, t *pacedTable, wait time.Duration) {
	if t.timer != nil {
		return
	}
	ctx = context.WithoutCancel(ctx)
	t.timer = time.AfterFunc(wait, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.closed {
			return
		}
		t.timer = nil
		ctx, cancel := context.WithTimeout(ctx, reportTimeout)
		defer cancel()
		_ = r.write(ctx, t) // tried again later
	})
}

const (
	reportEvery = 15 * time.Second
	// reportTimeout bounds a write no caller waits for.
	reportTimeout = 10 * time.Second
)

// close writes what waits, as when the destination's engine stops.
func (r *pacedReporter) close(ctx context.Context) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reportTimeout)
	defer cancel()
	for _, t := range r.tables {
		_ = r.write(ctx, t) // the engine stops all the same
	}
}
