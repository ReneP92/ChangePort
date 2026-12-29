package sink

import (
	"slices"
	"time"

	"github.com/ReneP92/changeport/internal/cdc"
)

// How a streaming destination's tables start (docs/snowflake.md, Streaming).
const (
	// streamingAtOnce is how many of a destination's tables run at once.
	streamingAtOnce = 8
	// gatherFor is how long after a table's start its next one waits, in
	// which its changes gather into one merge. Each start costs Snowflake's
	// cloud services as much whatever it lands, so that 8 tables starting
	// every 5 seconds cost twice their warehouse.
	gatherFor = 15 * time.Second
	// retryFirst is how long a table waits after its first failure for a
	// passing reason, and retryAtMost after its later ones, each waiting
	// twice as long as the one before.
	retryFirst  = 5 * time.Second
	retryAtMost = time.Minute
	// retryStoppedEvery is how often a stopped table is tried: more often
	// would keep the warehouse awake for a table that lands nothing.
	retryStoppedEvery = 5 * time.Minute
)

type outcomeKind int

const (
	caughtUp outcomeKind = iota
	// failed is a start that failed for a passing reason.
	failed
	// stopped is a table that needs someone to put it right.
	stopped
	// signInRefused is an account that no longer lets the destination's
	// user in, which stops every table.
	signInRefused
)

// outcome is how a table's start ended.
type outcome struct {
	kind outcomeKind
	// next is, of a table that caught up, the end it read to in each of its
	// topic's partitions.
	next []int64
	// copyOnly says only the table's resync's copy caught up, while the
	// table itself waits for it.
	copyOnly bool
	// again says the table's resync has more to do now.
	again bool
	// err is why the account refused the sign-in.
	err error
}

// schedule decides when a streaming destination's tables start. It does no
// I/O and reads no clock, and is used from one goroutine.
type schedule struct {
	tables []*scheduled
	// refused says the account refused the last sign-in: until one works,
	// one table at a time tries, from refusedUntil on: the trial.
	refused      bool
	refusedUntil time.Time
	trial        *scheduled
}

type scheduled struct {
	table   cdc.Table
	running bool
	// removed says the destination no longer has the table, whose start is
	// still under way.
	removed bool
	// now says the table starts whatever it waits for.
	now bool
	// reached are the ends the table caught up with, if reaches; else it
	// failed or stopped, and is tried again at notBefore whatever its topic
	// got.
	reaches   bool
	reached   []int64
	copyOnly  bool
	notBefore time.Time
	failures  int
	// ends are where the topic's partitions last ended, and waitingSince is
	// when the oldest change the table waits with was seen; zero if none.
	ends         []int64
	waitingSince time.Time
}

// keep has the schedule's tables be the destination's. A new one starts at
// once.
func (s *schedule) keep(tables []cdc.Table) {
	for _, t := range s.tables {
		t.removed = !slices.Contains(tables, t.table)
	}
	s.tables = slices.DeleteFunc(s.tables, func(t *scheduled) bool { return t.removed && !t.running })
	for _, table := range tables {
		if s.find(table) == nil {
			s.tables = append(s.tables, &scheduled{table: table, now: true})
		}
	}
}

func (s *schedule) find(table cdc.Table) *scheduled {
	i := slices.IndexFunc(s.tables, func(t *scheduled) bool { return t.table == table })
	if i < 0 {
		return nil
	}
	return s.tables[i]
}

// observe takes where the tables' topics end now, by partition, and returns
// the tables that have everything. A topic that does not exist has no ends.
func (s *schedule) observe(ends map[cdc.Table][]int64, now time.Time) (upToDate []cdc.Table) {
	for _, t := range s.tables {
		seen, exists := ends[t.table]
		if !exists {
			t.ends = nil
			continue
		}
		moved := !slices.Equal(seen, t.ends)
		t.ends = seen
		if t.reaches && !t.running && passes(t.reached, seen) {
			// The topic was made again: were it as long as before by the
			// table's next start, the table would seem to have it all.
			t.reached = nil
		}
		switch {
		case t.running:
			if moved && t.waitingSince.IsZero() {
				t.waitingSince = now
			}
		case !t.reaches:
		case slices.Equal(seen, t.reached):
			t.waitingSince = time.Time{}
			if !t.copyOnly {
				upToDate = append(upToDate, t.table)
			}
		case t.waitingSince.IsZero():
			t.waitingSince = now
		}
	}
	return upToDate
}

// due returns the tables to start now, those waiting longest first, as many
// as may still run at once, and has them running.
func (s *schedule) due(now time.Time) []cdc.Table {
	free := streamingAtOnce - s.running()
	if s.refused {
		if now.Before(s.refusedUntil) || s.running() > 0 {
			return nil
		}
		free = 1
	}
	var ready []*scheduled
	for _, t := range s.tables {
		if !t.running && t.ready(now) {
			ready = append(ready, t)
		}
	}
	slices.SortStableFunc(ready, func(a, b *scheduled) int { return a.waitingSince.Compare(b.waitingSince) })
	var due []cdc.Table
	for _, t := range ready[:min(len(ready), max(free, 0))] {
		t.running, t.now, t.waitingSince = true, false, time.Time{}
		t.notBefore = now.Add(gatherFor)
		if s.refused {
			s.trial = t
		}
		due = append(due, t.table)
	}
	return due
}

func (t *scheduled) ready(now time.Time) bool {
	return t.now || !now.Before(t.notBefore) && (!t.reaches || !t.waitingSince.IsZero())
}

// finished takes how a table's start ended.
func (s *schedule) finished(table cdc.Table, o outcome, now time.Time) {
	t := s.find(table)
	if t == nil || !t.running {
		return
	}
	t.running = false
	if t.removed {
		s.tables = slices.DeleteFunc(s.tables, func(other *scheduled) bool { return other == t })
	}
	t.now = t.now || o.again
	t.reaches, t.reached, t.copyOnly = o.kind == caughtUp, o.next, o.copyOnly
	switch o.kind {
	case caughtUp:
		t.failures = 0
		// The ends seen while it ran may be from before it listed its own.
		if !passes(t.ends, t.reached) {
			t.waitingSince = time.Time{}
		} else if t.waitingSince.IsZero() {
			t.waitingSince = now
		}
	case failed:
		t.notBefore = now.Add(min(retryFirst<<min(t.failures, 10), retryAtMost))
		t.failures++
	case stopped:
		t.failures = 0
		t.notBefore = now.Add(retryStoppedEvery)
	case signInRefused:
		t.failures = 0
		s.refused, s.refusedUntil, s.trial = true, now.Add(retryStoppedEvery), nil
		// Each now says that it stopped, so each starts to say otherwise.
		for _, other := range s.tables {
			other.now = true
		}
		return
	}
	// A start from before the refusal says nothing of the next sign-in.
	if t != s.trial {
		return
	}
	s.trial = nil
	if o.kind == failed {
		s.refusedUntil = now.Add(retryAtMost)
		return
	}
	s.refused = false
}

// passes reports whether a partition ends after where another list of the
// topic's partitions has it, as where a table got to, or is not in it.
func passes(ends, reached []int64) bool {
	for p, end := range ends {
		if p >= len(reached) || end > reached[p] {
			return true
		}
	}
	return false
}

// startNow has tables start at once, or once more after a start under way,
// as when an admin put right what stopped them.
func (s *schedule) startNow(tables ...cdc.Table) {
	for _, table := range tables {
		if t := s.find(table); t != nil {
			t.now = true
		}
	}
	s.refusedUntil = time.Time{}
}

// saysWhy reports whether a refused sign-in says why the account refuses
// the destination: the first one does, and later its trials', whose reason
// may be another.
func (s *schedule) saysWhy(table cdc.Table) bool {
	return !s.refused || s.trial != nil && s.trial.table == table
}

// behind returns the tables whose last start failed or stopped.
func (s *schedule) behind() []cdc.Table {
	var tables []cdc.Table
	for _, t := range s.tables {
		if !t.reaches && !t.running {
			tables = append(tables, t.table)
		}
	}
	return tables
}

// running is how many tables' starts are under way.
func (s *schedule) running() int {
	n := 0
	for _, t := range s.tables {
		if t.running {
			n++
		}
	}
	return n
}
