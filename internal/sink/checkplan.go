package sink

import (
	"cmp"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/rowcount"
)

// When a destination's tables are checked (docs/snowflake.md, Row counts).
const (
	checkEvery = 24 * time.Hour
	// checkAgain is how long after a check without a result the next one
	// waits; each in a row waits twice as long as the one before, up to
	// checkEvery, as counting a large table in vain costs its database as
	// much as counting it.
	checkAgain = time.Hour
	// anyTime is the slowest pace at which a check starts whenever it is
	// due. At a slower one the checks start so that Postgres is counted by
	// the next catch-up, in leadAtLeast and half as much again as the tables
	// due then last took, one after the other.
	anyTime     = 15 * time.Minute
	leadAtLeast = 2 * time.Minute
	// A table not counted since the sink started is taken to have as many
	// rows counted a second as a slow database manages, and connectFor to
	// begin and end a count.
	countsPerSecond = 50_000
	connectFor      = 5 * time.Second
	// early is how much earlier than a day after its last check a table may
	// be checked at such a pace, whose catch-ups come no later than that.
	early = time.Hour
	// staysAwake is how long after a merge the warehouse still runs, which
	// Snowflake suspends after a minute at the soonest.
	staysAwake = 45 * time.Second
)

type checkStage int

const (
	idleCheck checkStage = iota
	// countingRows is a check that counts Postgres.
	countingRows
	// waitingToLand is a check that waits to count Snowflake.
	waitingToLand
	// comparing is a check that counts Snowflake.
	comparing
)

// checkPlan decides when a destination's tables are checked. It does no I/O
// and reads no clock.
type checkPlan struct {
	tables []*plannedCheck
	// interval is the destination's pace, zero while it streams, and catchUp
	// when its tables catch up next.
	interval time.Duration
	catchUp  time.Time
	// leadAtMost is how long before a catch-up checks start at the earliest,
	// if it is set, as the topics must still hold the changes since.
	leadAtMost time.Duration
	// awakeAt is when the destination's warehouse last ran.
	awakeAt time.Time
}

type plannedCheck struct {
	table cdc.Table
	// checkable says the table may be checked: it was copied, and is
	// neither stopped, refused nor being resynced.
	checkable bool
	// request is the last check asked for, and resyncedAt when the table's
	// last resync was done.
	request    string
	resyncedAt time.Time
	// check is the table's status.
	check v1alpha1.TableRowCheck
	// failures are how many checks in a row gave no result, as far as this
	// sink knows, and took is how long counting Postgres last took in all.
	failures int
	took     time.Duration

	stage checkStage
	// landed says Snowflake has all that the check waits for, and prompt
	// that it then counts Snowflake even if that wakes the warehouse.
	landed, prompt bool
}

func (p *checkPlan) find(table cdc.Table) *plannedCheck {
	i := slices.IndexFunc(p.tables, func(t *plannedCheck) bool { return t.table == table })
	if i < 0 {
		return nil
	}
	return p.tables[i]
}

// next returns the table to check now, if there is one: those asked for
// first, and then the one checked longest ago. One table at a time is
// counted in Postgres, while others may wait for Snowflake.
func (p *checkPlan) next(now time.Time) (cdc.Table, bool) {
	var next *plannedCheck
	starts := p.catchUp.Add(-p.lead())
	for _, t := range p.tables {
		if t.stage == countingRows {
			return cdc.Table{}, false
		}
		if p.due(t, now, starts) && (next == nil || t.before(next)) {
			next = t
		}
	}
	if next == nil {
		return cdc.Table{}, false
	}
	return next.table, true
}

func (t *plannedCheck) requested() bool {
	return t.request != "" && t.request != t.check.RequestedAt
}

// first reports whether the table has no result since it was copied last.
func (t *plannedCheck) first() bool {
	return t.check.CheckedAt == nil || t.resyncedAt.After(t.check.CheckedAt.Time)
}

func (t *plannedCheck) before(other *plannedCheck) bool {
	if t.requested() != other.requested() {
		return t.requested()
	}
	checkedAt := func(t *plannedCheck) time.Time {
		if t.first() {
			return time.Time{}
		}
		return t.check.CheckedAt.Time
	}
	return checkedAt(t).Before(checkedAt(other))
}

// due reports whether a table is to be checked now, if those due by the next
// catch-up are to start at a time.
func (p *checkPlan) due(t *plannedCheck, now, starts time.Time) bool {
	if !t.checkable || t.stage != idleCheck {
		return false
	}
	if t.requested() {
		return true
	}
	if at := t.check.AttemptedAt; at != nil && (t.check.CheckedAt == nil || at.After(t.check.CheckedAt.Time)) && !t.resyncedAt.After(at.Time) {
		wait := min(checkAgain<<min(max(t.failures-1, 0), 10), checkEvery)
		if now.Before(at.Add(wait)) {
			return false
		}
	}
	if t.first() {
		return true
	}
	if p.interval <= anyTime {
		return !now.Before(t.check.CheckedAt.Add(checkEvery))
	}
	return p.dueByCatchUp(t) && !now.Before(starts)
}

func (p *checkPlan) dueByCatchUp(t *plannedCheck) bool {
	return t.first() || !p.catchUp.Before(t.check.CheckedAt.Add(checkEvery-early))
}

// lead is how long before the next catch-up the checks due by then start.
func (p *checkPlan) lead() time.Duration {
	var all time.Duration
	for _, t := range p.tables {
		if t.stage == countingRows || t.stage == idleCheck && t.checkable && p.dueByCatchUp(t) {
			all += t.takes()
		}
	}
	lead := leadAtLeast + all*3/2
	if p.leadAtMost > 0 {
		lead = min(lead, p.leadAtMost)
	}
	return lead
}

// takes is how long counting the table in Postgres is expected to take.
func (t *plannedCheck) takes() time.Duration {
	if t.took > 0 {
		return t.took
	}
	return connectFor + time.Duration(t.check.Postgres/countsPerSecond)*time.Second
}

// compares returns the tables to count in Snowflake now: those whose check
// is prompt, and the others once the warehouse runs anyway or, after a day
// in which it did not, all of them together.
func (p *checkPlan) compares(now time.Time) []cdc.Table {
	awake := now.Sub(p.awakeAt) < staysAwake
	if !awake && now.Sub(p.awakeAt) >= checkEvery {
		_, more := p.next(now)
		awake = !more && !slices.ContainsFunc(p.tables, func(t *plannedCheck) bool { return t.stage == countingRows })
	}
	var tables []cdc.Table
	for _, t := range p.tables {
		if t.stage == waitingToLand && t.landed && (awake || t.prompt) {
			tables = append(tables, t.table)
		}
	}
	return tables
}

// judge returns a table's status after a check that compared its counts. A
// confirmed difference stays one until a check matches or a resync. Of a
// change of the partitions Postgres publishes nothing, so a new difference
// that one explains is known.
func judge(before v1alpha1.TableRowCheck, c comparison, partitions rowcount.Partitions, resyncedAt time.Time) v1alpha1.TableRowCheck {
	at := &metav1.Time{Time: c.At.UTC()}
	resynced := before.CheckedAt != nil && resyncedAt.After(before.CheckedAt.Time)
	last, known := before.Result, before.Known
	after := before
	after.Postgres, after.Snowflake, after.CheckedAt, after.Partitions = c.Postgres, c.Snowflake, at, partitions.Note()
	after.Running, after.Percent, after.NotChecked, after.Ranges = "", 0, "", nil
	if resynced {
		last, known = "", 0
	}
	difference := c.difference()
	explained := false
	// Before the first check, a table whose partitions were not noted was
	// not seen while it was copied.
	if before.Result != "" || before.Partitions != "" {
		switch partitions.Since(before.Partitions) {
		case rowcount.PartitionsAdded:
			explained = difference < known
		case rowcount.PartitionsChanged:
			explained = true
		}
	}
	// A change of a row Snowflake lacks lands it, and a delete of one leaves
	// Postgres without it, too.
	fewerLacking := known < difference && difference < 0
	switch {
	case difference == 0:
		after.Result, after.MatchedAt, known = v1alpha1.RowCheckMatch, at, 0
	case difference == known:
		after.Result = v1alpha1.RowCheckKnown
	case last != v1alpha1.RowCheckDiffers && explained:
		after.Result, after.KnownSince, known = v1alpha1.RowCheckKnown, at, difference
	case last != v1alpha1.RowCheckDiffers && fewerLacking:
		after.Result, known = v1alpha1.RowCheckKnown, difference
	default:
		after.Result, after.Ranges = v1alpha1.RowCheckDiffers, largest(c.Ranges)
		if last != v1alpha1.RowCheckDiffers {
			after.FoundAt = at
		}
	}
	after.Known = known
	if known == 0 {
		after.KnownSince = nil
	}
	if after.Result != v1alpha1.RowCheckDiffers && after.SavedTable == "" {
		after.FoundAt = nil
	}
	return after
}

// largest returns the ranges that differ most, as many as a status holds.
func largest(ranges []rangeDifference) []v1alpha1.RowCheckRange {
	difference := func(r rangeDifference) int64 { return max(r.Postgres-r.Snowflake, r.Snowflake-r.Postgres) }
	ranges = slices.Clone(ranges)
	slices.SortStableFunc(ranges, func(a, b rangeDifference) int { return cmp.Compare(difference(b), difference(a)) })
	var kept []v1alpha1.RowCheckRange
	for _, r := range ranges[:min(len(ranges), v1alpha1.MaxRowCheckRanges)] {
		kept = append(kept, v1alpha1.RowCheckRange{After: r.After, To: r.To, Postgres: r.Postgres, Snowflake: r.Snowflake})
	}
	return kept
}
