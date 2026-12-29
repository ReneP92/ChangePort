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
// the tables' merges added up, all in one write each reportEvery at most, so
// that the sink does not write the destination's status in Kubernetes with
// every merge.
type pacedReporter struct {
	reporter Reporter

	mu     sync.Mutex
	tables map[cdc.Table]*pacedTable
	// writtenAt is when the last write was, and timer plans the next.
	writtenAt time.Time
	timer     *time.Timer
	closed    bool
}

type pacedTable struct {
	written Progress
	// pending is what the table did since it was last written, if waiting.
	pending Progress
	waiting bool
}

func newPacedReporter(reporter Reporter) *pacedReporter {
	return &pacedReporter{reporter: reporter, tables: map[cdc.Table]*pacedTable{}}
}

// Report implements Reporter, for one destination.
func (r *pacedReporter) Report(ctx context.Context, destination string, progress ...Progress) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	news := false
	for _, p := range progress {
		if p.resyncOnly {
			if err := r.reporter.Report(ctx, destination, p); err != nil {
				return err
			}
			continue
		}
		news = r.add(p) || news
	}
	if news || r.closed || time.Since(r.writtenAt) >= reportEvery {
		return r.write(ctx, destination)
	}
	r.later(ctx, destination, reportEvery-time.Since(r.writtenAt))
	return nil
}

// add adds progress to what its table did since it was last written, and
// reports whether it says something new, more than merges.
func (r *pacedReporter) add(progress Progress) (news bool) {
	t, known := r.tables[progress.Table]
	if !known {
		t = &pacedTable{}
		r.tables[progress.Table] = t
	}
	if t.waiting {
		progress.Merged += t.pending.Merged
		if t.pending.LatestChangeAt.After(progress.LatestChangeAt) {
			progress.LatestChangeAt = t.pending.LatestChangeAt
		}
	}
	t.pending, t.waiting = progress, true
	return !known || progress.State != t.written.State || progress.Message != t.written.Message ||
		!equality.Semantic.DeepEqual(progress.StoppedAt, t.written.StoppedAt)
}

// write writes what the tables did since they were last written. What cannot
// be written waits for the next time.
func (r *pacedReporter) write(ctx context.Context, destination string) error {
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
	var waiting []*pacedTable
	var progress []Progress
	for _, t := range r.tables {
		if t.waiting {
			waiting, progress = append(waiting, t), append(progress, t.pending)
		}
	}
	if len(progress) == 0 {
		return nil
	}
	if err := r.reporter.Report(ctx, destination, progress...); err != nil {
		if !r.closed {
			r.later(ctx, destination, reportEvery)
		}
		return err
	}
	r.writtenAt = time.Now()
	for _, t := range waiting {
		t.written, t.waiting = t.pending, false
	}
	return nil
}

// later writes what the tables did after a wait, unless that is planned.
func (r *pacedReporter) later(ctx context.Context, destination string, wait time.Duration) {
	if r.timer != nil {
		return
	}
	ctx = context.WithoutCancel(ctx)
	r.timer = time.AfterFunc(wait, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.closed {
			return
		}
		r.timer = nil
		ctx, cancel := context.WithTimeout(ctx, reportTimeout)
		defer cancel()
		_ = r.write(ctx, destination) // tried again later
	})
}

const (
	reportEvery = 15 * time.Second
	// reportTimeout bounds a write no caller waits for.
	reportTimeout = 10 * time.Second
)

// close writes what waits, as when the destination's engine stops.
func (r *pacedReporter) close(ctx context.Context, destination string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reportTimeout)
	defer cancel()
	_ = r.write(ctx, destination) // the engine stops all the same
}
