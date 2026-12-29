// Package delivery decides whether a destination's table has every change of
// its source, from the sink's schedule, the agent's lag and the source's
// slot (docs/snowflake.md).
package delivery

import "time"

// State is whether a table has every change of its source.
type State string

const (
	// Late is a table overdue: it has not caught up for longer than its
	// destination's pace and the customer's threshold, and is not known to
	// have nothing waiting. While it streams, it is one that has not for
	// longer than the streaming threshold, or has a change older than that.
	Late State = "Late"
	// Starting is a table that has not caught up once yet, or whose
	// existing rows are still to come.
	Starting State = "Starting"
	// SourceBehind is a table whose source has not read all of its
	// database, so that changes may be missing that nothing counts.
	SourceBehind State = "SourceBehind"
	// Unknown is a table whose lag or source was not measured lately.
	Unknown State = "Unknown"
	// Waiting is a table with changes in Kafka for its next catch-up.
	Waiting State = "Waiting"
	// UpToDate is a table with everything.
	UpToDate State = "UpToDate"
)

// Fresh is how old a measurement may be to be believed.
const Fresh = 45 * time.Second

// Lag is what waits in Kafka for a table, and when that was measured.
type Lag struct {
	Messages int64
	// Oldest is how long the oldest of them had waited.
	Oldest     time.Duration
	MeasuredAt time.Time
}

// Source is a Postgres source's slot, as last read; all are zero when it
// never was.
type Source struct {
	CheckedAt, BehindSince time.Time
	// RecoveredAt is when the source was first seen reading its database
	// after it was behind or its slot went unread.
	RecoveredAt time.Time
}

// Table is what is known of a destination's table.
type Table struct {
	Now             time.Time
	Pace, Threshold time.Duration
	// Streaming says the table catches up as its changes arrive, at no pace,
	// and StreamThreshold is how long one may wait before it is late.
	Streaming       bool
	StreamThreshold time.Duration
	// CaughtUpAt is when the table last caught up, and LandingSince when the
	// sink began landing it; zero when unknown.
	CaughtUpAt, LandingSince time.Time
	// Loading says the table's existing rows are not all in Kafka yet, so
	// that it lacks some even when it has everything its topic holds.
	Loading bool
	// Resyncing says the table is being copied again, for which its changes
	// wait.
	Resyncing bool
	// Lag is nil when not measured.
	Lag *Lag
	// Source is nil for a custom source, whose programs write to Kafka
	// themselves.
	Source *Source
}

// Judge decides a table's state: the first of Late, Starting, SourceBehind,
// Unknown and Waiting that holds, or else UpToDate, if the lag was measured
// since the source last recovered, and Unknown until then. The alerts
// SnowflakeTableBehind and SnowflakeStreamBehind follow the same rule for
// Late (deploy/base/alerting/rules).
func Judge(t Table) State {
	switch {
	case t.late():
		return Late
	case t.CaughtUpAt.IsZero(), t.Loading:
		return Starting
	case t.Source != nil && !t.Source.BehindSince.IsZero():
		return SourceBehind
	case !t.LagKnown(), t.Source != nil && !t.fresh(t.Source.CheckedAt):
		return Unknown
	case t.Lag.Messages > 0:
		return Waiting
	case !t.countedSinceRecovery():
		return Unknown
	default:
		return UpToDate
	}
}

func (t Table) late() bool {
	nothingWaits := t.LagKnown() && t.Lag.Messages == 0
	if t.Streaming && !t.CaughtUpAt.IsZero() {
		if t.Loading || t.Resyncing || nothingWaits {
			return false
		}
		return t.LagKnown() && t.Lag.Oldest > t.StreamThreshold || t.Now.Sub(t.CaughtUpAt) > t.StreamThreshold
	}
	since, allowed := t.CaughtUpAt, t.Pace+t.Threshold
	if since.IsZero() {
		since = t.LandingSince
	}
	if t.Streaming {
		allowed = t.Threshold
	}
	return !since.IsZero() && t.Now.Sub(since) > allowed && !nothingWaits
}

// LagKnown reports whether the table's lag tells what waits for it: it was
// measured lately, and the table caught up once. Until then its consumer
// group's position may be one an earlier destination of the name left.
func (t Table) LagKnown() bool {
	return t.Lag != nil && t.fresh(t.Lag.MeasuredAt) && !t.CaughtUpAt.IsZero()
}

// countedSinceRecovery reports whether the lag was measured after the source
// recovered. The times are of whole seconds, so that an equal one may be of
// before.
func (t Table) countedSinceRecovery() bool {
	return t.Source == nil || t.Lag.MeasuredAt.After(t.Source.RecoveredAt)
}

func (t Table) fresh(measuredAt time.Time) bool { return t.Now.Sub(measuredAt) <= Fresh }
