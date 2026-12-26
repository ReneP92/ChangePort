package controller

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
)

// reading is a look at a slot: where the database's WAL ended, and up to
// where the source confirmed it.
type reading struct {
	at              time.Duration
	end, confirmed  int64
	slotDoesntExist bool
}

func (r reading) state() cdc.SlotState {
	return cdc.SlotState{Exists: !r.slotDoesntExist, WALEnd: r.end, Confirmed: r.confirmed}
}

const testSource = types.UID("app")

func TestReadPositions(t *testing.T) {
	seconds := func(at int, end, confirmed int64) reading {
		return reading{at: time.Duration(at) * time.Second, end: end, confirmed: confirmed}
	}
	stopped := []reading{seconds(0, 100, 100), seconds(15, 200, 100), seconds(30, 300, 100), seconds(35, 300, 100)}
	// Never is a source that is not behind.
	const never = -1 * time.Second
	for name, c := range map[string]struct {
		readings    []reading
		behindSince time.Duration
		recheck     bool
	}{
		"keeps reading":         {[]reading{seconds(0, 100, 90), seconds(15, 200, 100), seconds(30, 300, 200)}, never, false},
		"confirms a bit late":   {stopped[:3], never, true},
		"stopped":               {stopped, 0, false},
		"reads again":           {append(stopped[:4:4], seconds(50, 400, 300)), never, false},
		"idle database":         {[]reading{seconds(0, 100, 100), seconds(15, 100, 100), seconds(60, 100, 100)}, never, false},
		"never confirmed":       {[]reading{seconds(0, 100, 0), seconds(15, 200, 0), seconds(30, 300, 0)}, 0, false},
		"an earlier position":   {[]reading{seconds(0, 900, 900), seconds(15, 100, 50)}, never, false},
		"behind, then restored": {append(stopped[:4:4], seconds(50, 90, 10)), never, false},
		"its slot is gone":      {append(stopped[:4:4], reading{at: 50 * time.Second, slotDoesntExist: true}), never, false},
	} {
		t.Run(name, func(t *testing.T) {
			var positions readPositions
			var since time.Time
			var recheck bool
			for _, r := range c.readings {
				since, recheck = positions.observe(testSource, nil, r.state(), testNow.Add(r.at))
			}
			want := time.Time{}
			if c.behindSince != never {
				want = testNow.Add(c.behindSince)
			}
			if !since.Equal(want) || recheck != c.recheck {
				t.Errorf("behind since %v, look again soon %v; want %v and %v", since, recheck, want, c.recheck)
			}
		})
	}
}

// A source that reads slower than its database writes is behind by how long
// ago what it confirms was written, however long that goes on.
func TestReadPositionsOfASlowSource(t *testing.T) {
	var positions readPositions
	var since time.Time
	const day = 24 * time.Hour
	for at := time.Duration(0); at <= day; at += 15 * time.Second {
		written := int64(at / time.Second)
		since, _ = positions.observe(testSource, nil, cdc.SlotState{Exists: true, WALEnd: written, Confirmed: written / 2}, testNow.Add(at))
	}
	// It confirms what was written 12 hours in, 12 hours later. Positions
	// thin out as they age, so it may say a little longer.
	if behind := testNow.Add(day).Sub(since); behind < 12*time.Hour || behind > 13*time.Hour {
		t.Errorf("behind by %v, want 12 hours, an hour more at most", behind)
	}
	if n := len(positions.sources[testSource].unconfirmed); n > maxPositions {
		t.Errorf("%d positions kept, want %d at most", n, maxPositions)
	}
}

// After the controller restarts, the source's status says what it knew.
func TestReadPositionsAfterARestart(t *testing.T) {
	last := &v1alpha1.SlotStatus{CheckedAt: metav1.NewTime(testNow), WALEnd: 100}
	now := testNow.Add(45 * time.Second)
	var healthy readPositions
	if since, recheck := healthy.observe(testSource, last, cdc.SlotState{Exists: true, WALEnd: 300, Confirmed: 100}, now); !since.IsZero() || recheck {
		t.Errorf("a source that confirmed the last position is behind since %v, look again soon %v", since, recheck)
	}
	stopped := metav1.NewTime(testNow.Add(-10 * time.Minute))
	last.BehindSince = &stopped
	var stuck readPositions
	if since, _ := stuck.observe(testSource, last, cdc.SlotState{Exists: true, WALEnd: 300, Confirmed: 50}, now); !since.Equal(stopped.Time) {
		t.Errorf("a source still stopped is behind since %v, want %v as before the restart", since, stopped)
	}
	// A status of before the positions were kept says nothing.
	var older readPositions
	if since, _ := older.observe(testSource, &v1alpha1.SlotStatus{CheckedAt: metav1.NewTime(testNow)}, cdc.SlotState{Exists: true, WALEnd: 300, Confirmed: 50}, now); !since.IsZero() {
		t.Errorf("without a position in its status, a source is behind since %v at the first look", since)
	}
}
