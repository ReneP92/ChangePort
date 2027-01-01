// Package rowcount counts the rows of a table in a customer's Postgres in
// short pieces while it is being written, and works out which changes the
// pieces missed, so that the count can be compared exactly with a
// warehouse's (docs/snowflake.md, Row counts).
package rowcount

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Snapshot is what a query saw, as pg_current_snapshot() tells it: every
// transaction that had committed before the query began. Transactions have
// Postgres's 64-bit IDs, which never repeat.
type Snapshot struct {
	// Xmin is the oldest transaction that was still running, and Xmax the
	// first that had not begun.
	Xmin, Xmax uint64
	// Running are those between them that were still running, in order.
	Running []uint64
}

// ParseSnapshot reads a pg_snapshot's text, xmin:xmax:running.
func ParseSnapshot(text string) (Snapshot, error) {
	parts := strings.Split(text, ":")
	if len(parts) != 3 {
		return Snapshot{}, fmt.Errorf("%q is not a snapshot", text)
	}
	var s Snapshot
	var err error
	if s.Xmin, err = strconv.ParseUint(parts[0], 10, 64); err != nil {
		return Snapshot{}, fmt.Errorf("the snapshot %q: %w", text, err)
	}
	if s.Xmax, err = strconv.ParseUint(parts[1], 10, 64); err != nil {
		return Snapshot{}, fmt.Errorf("the snapshot %q: %w", text, err)
	}
	if s.Xmax < s.Xmin {
		return Snapshot{}, fmt.Errorf("the snapshot %q ends before it begins", text)
	}
	if parts[2] == "" {
		return s, nil
	}
	for part := range strings.SplitSeq(parts[2], ",") {
		xid, err := strconv.ParseUint(part, 10, 64)
		if err != nil {
			return Snapshot{}, fmt.Errorf("the snapshot %q: %w", text, err)
		}
		s.Running = append(s.Running, xid)
	}
	slices.Sort(s.Running)
	return s, nil
}

// Sees reports whether the query saw the changes of a transaction that
// committed.
func (s Snapshot) Sees(xid uint64) bool {
	if xid < s.Xmin {
		return true
	}
	if xid >= s.Xmax {
		return false
	}
	_, running := slices.BinarySearch(s.Running, xid)
	return !running
}

// Widen returns the transaction whose ID's lower half is xid, which is all
// of it that logical replication sends: the one nearest to the snapshot, as
// Postgres lets no two that are in use be further apart.
func (s Snapshot) Widen(xid uint32) uint64 {
	const wrap = uint64(1) << 32
	wide := s.Xmax&^(wrap-1) | uint64(xid)
	switch {
	case wide > s.Xmax && wide-s.Xmax > wrap/2 && wide >= wrap:
		return wide - wrap
	case wide < s.Xmax && s.Xmax-wide > wrap/2:
		return wide + wrap
	}
	return wide
}
