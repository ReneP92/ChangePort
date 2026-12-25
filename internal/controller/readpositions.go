package controller

import (
	"slices"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
)

const (
	// confirmWithin is how long a source may take to confirm what its
	// database holds before it counts as behind: its slot confirms at each
	// heartbeat, every 10 seconds, and a few seconds later.
	confirmWithin = 20 * time.Second
	// recheckAfter is how soon a slot is read again when a position is about
	// to pass confirmWithin.
	recheckAfter = 5 * time.Second
	// maxPositions caps the positions kept of a source that is behind.
	maxPositions = 64
)

// readPositions remembers where each source's database's WAL ended at each
// reading of its slot, until the source confirms it, which tells since when
// the source has not read its database: neither its connector's state nor
// Debezium's metrics tell when a connector hangs or cannot connect.
type readPositions struct {
	mu      sync.Mutex
	sources map[types.UID]*sourcePositions
}

type sourcePositions struct {
	// unconfirmed are the positions the source has yet to confirm, oldest
	// first.
	unconfirmed []position
	// confirmed is when the WAL ended at the latest position confirmed.
	confirmed time.Time
	// recheck says the last reading asked to look again soon.
	recheck bool
}

// position is where a database's WAL ended at a time.
type position struct {
	at  time.Time
	end int64
}

// observe adds a reading, taken at now, to a source's positions. It returns
// since when the source is behind, zero while it is not, and whether to look
// again after recheckAfter. last is the reading in the source's status, for
// a controller that restarted since.
func (p *readPositions) observe(source types.UID, last *v1alpha1.SlotStatus, state cdc.SlotState, now time.Time) (behindSince time.Time, recheck bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !state.Exists {
		delete(p.sources, source)
		return time.Time{}, false
	}
	if p.sources == nil {
		p.sources = map[types.UID]*sourcePositions{}
	}
	s := p.sources[source]
	if s == nil {
		s = &sourcePositions{}
		if last != nil && last.WALEnd > 0 {
			s.unconfirmed = []position{{last.CheckedAt.Time, last.WALEnd}}
			if last.BehindSince != nil {
				s.confirmed = last.BehindSince.Time
			}
		}
	}
	// A database restored, or failed over to a replica that lacked some of
	// its WAL, writes its positions anew.
	if n := len(s.unconfirmed); n > 0 && state.WALEnd < s.unconfirmed[n-1].end {
		s = &sourcePositions{}
	}
	p.sources[source] = s

	s.unconfirmed = append(s.unconfirmed, position{now, state.WALEnd})
	for len(s.unconfirmed) > 0 && s.unconfirmed[0].end <= state.Confirmed {
		s.confirmed = s.unconfirmed[0].at
		s.unconfirmed = s.unconfirmed[1:]
	}
	if len(s.unconfirmed) > maxPositions {
		s.dropMostCrowded()
	}
	s.recheck = false
	if len(s.unconfirmed) == 0 {
		return time.Time{}, false
	}
	switch age := now.Sub(s.unconfirmed[0].at); {
	case age < confirmWithin:
		s.recheck = age >= confirmWithin-recheckAfter
		return time.Time{}, s.recheck
	case s.confirmed.IsZero():
		return s.unconfirmed[0].at, false
	default:
		return s.confirmed, false
	}
}

// dropMostCrowded drops the position, but the first and the last, whose
// neighbours are closest in time, which keeps the rest evenly spread.
func (s *sourcePositions) dropMostCrowded() {
	drop, closest := 1, time.Duration(-1)
	for i := 1; i < len(s.unconfirmed)-1; i++ {
		if gap := s.unconfirmed[i+1].at.Sub(s.unconfirmed[i-1].at); closest < 0 || gap < closest {
			drop, closest = i, gap
		}
	}
	s.unconfirmed = slices.Delete(s.unconfirmed, drop, drop+1)
}

// awaiting reports whether a source's last reading asked to look again after
// recheckAfter.
func (p *readPositions) awaiting(source types.UID) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.sources[source]
	return s != nil && s.recheck
}

// unread notes that a source's slot could not be read, which leaves looking
// again to the usual interval, as a database that does not answer takes up
// to its timeout each time.
func (p *readPositions) unread(source types.UID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if s := p.sources[source]; s != nil {
		s.recheck = false
	}
}

// forget drops a deleted source's positions.
func (p *readPositions) forget(source types.UID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.sources, source)
}
