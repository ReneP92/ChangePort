package sink

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/rowcount"
	"github.com/ReneP92/changeport/internal/snowflake"
)

const (
	// lookAtChecks is how often a destination's checks look what is due.
	lookAtChecks = 5 * time.Second
	keepSaved    = v1alpha1.RowCheckKeepsCopy
	// sayPercent is how often a check's progress is written at most.
	sayPercent = time.Minute
	// maxLanding is how long a check waits for Snowflake, besides twice the
	// destination's pace.
	maxLanding = 48 * time.Hour
	// comparingAtOnce is how many of a destination's tables are counted in
	// Snowflake at once.
	comparingAtOnce = 4
)

const (
	reasonCutShort   = "The check was cut short, as by an update of Changeport or a pause."
	reasonForNow     = "Changeport could not finish the check for now."
	reasonResynced   = "The table is being resynced."
	reasonCopied     = "The table is still being copied."
	reasonStopped    = "The table stopped."
	reasonRefused    = "The table misses changes until it is resynced."
	reasonPaused     = "The source is paused."
	reasonNoPassword = "Changeport could not read the source's password."
	reasonNotLanded  = "Snowflake did not get the table's latest changes in time."
)

// rowChecks runs the checks of one destination's tables beside its engine,
// whose catch-ups it only waits for, and keeps their statuses.
type rowChecks struct {
	checker *checker
	// latest is the destination as it is now, and its pace.
	latest func() (Destination, time.Duration)
	// open signs in to the destination's account, for one of its tables.
	open     func(ctx context.Context, d Destination, warehouseTable string) (w warehouse, closeIt func(), err error)
	reporter Reporter
	logger   *slog.Logger
	now      func() time.Time
	// every is lookAtChecks, and retry how long a count of Snowflake that
	// failed for now waits before the next.
	every, retry time.Duration

	// look has the checks look at once, and hurry a destination in batch
	// catch up the tables that hurries names.
	look, hurry chan struct{}
	comparing   chan struct{}
	running     sync.WaitGroup

	// writing has one write at a time, so that none writes a status older
	// than the one before.
	writing sync.Mutex

	mu     sync.Mutex
	plan   checkPlan
	states map[*plannedCheck]*checkState
	// landings are where the tables last caught up to. One can come before
	// the checks know its table, and a quiet table's comes only once.
	landings map[cdc.Table]Position
}

// checkState is what the checks keep of a table besides its plan.
type checkState struct {
	// cancel ends the table's running check, and release, while it waits
	// for Snowflake, has it go on.
	cancel  context.CancelCauseFunc
	run     *checkRun
	release chan struct{}
	// hurries says the running check has the table catch up at once, and
	// hurriedAt when it last asked.
	hurries   bool
	hurriedAt time.Time
	// unwritten says the status changed since it was written.
	unwritten bool
	percentAt time.Time
	// noted says the table's partitions were noted, or that they cannot be
	// before tryAfter, as its saved copy cannot be dropped.
	noted    bool
	tryAfter time.Time
}

func newRowChecks(checker *checker, latest func() (Destination, time.Duration), reporter Reporter, logger *slog.Logger) *rowChecks {
	return &rowChecks{
		checker: checker, latest: latest, open: openWarehouse, reporter: reporter, logger: logger, now: time.Now, every: lookAtChecks, retry: time.Minute,
		look: make(chan struct{}, 1), hurry: make(chan struct{}, 1), comparing: make(chan struct{}, comparingAtOnce), states: map[*plannedCheck]*checkState{}, landings: map[cdc.Table]Position{},
	}
}

// openWarehouse opens a session of its own, so that a check never holds up
// the table's catch-ups.
func openWarehouse(ctx context.Context, d Destination, warehouseTable string) (warehouse, func(), error) {
	db := snowflake.Open(d.Account)
	session, err := OpenSession(ctx, db)
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	session.take(d.Names, warehouseTable, d.retentionDays())
	return session, func() {
		_ = session.Close()
		_ = db.Close()
	}, nil
}

// run checks the destination's tables until ctx ends, and returns once every
// check has ended and its status is written.
func (c *rowChecks) run(ctx context.Context) {
	ticker := time.NewTicker(c.every)
	defer ticker.Stop()
	for ctx.Err() == nil {
		c.step(ctx)
		select {
		case <-ctx.Done():
		case <-ticker.C:
		case <-c.look:
		}
	}
	c.running.Wait()
	last, cancel := context.WithTimeout(context.WithoutCancel(ctx), reportTimeout)
	defer cancel()
	_ = c.write(last)
}

// step follows the destination as it is now, and starts what is due.
func (c *rowChecks) step(ctx context.Context) {
	d, interval := c.latest()
	now := c.now()
	c.mu.Lock()
	c.follow(d, interval)
	c.adopt()
	c.tidy(ctx, d, now)
	if table, ok := c.plan.next(now); ok {
		c.start(ctx, d, c.plan.find(table), now)
	}
	if tables := c.plan.compares(now); len(tables) > 0 {
		c.plan.awakeAt = now
		for _, table := range tables {
			p := c.plan.find(table)
			p.stage = comparing
			close(c.states[p].release)
		}
	}
	for p, state := range c.states {
		if p.stage == waitingToLand && state.hurries && !p.landed && now.Sub(state.hurriedAt) >= time.Minute {
			state.hurriedAt = now
			signal(c.hurry)
		}
	}
	c.mu.Unlock()
	_ = c.write(ctx)
}

// signal wakes what waits for a channel of one place.
func signal(channel chan struct{}) {
	select {
	case channel <- struct{}{}:
	default:
	}
}

// follow takes the destination's tables as they are now, and ends the checks
// of those that may not be checked any more.
func (c *rowChecks) follow(d Destination, interval time.Duration) {
	c.plan.interval = interval
	if d.Streaming {
		c.plan.interval = 0
	}
	c.plan.leadAtMost = 0
	if d.Postgres != nil {
		c.plan.leadAtMost = d.Postgres.Retention / 2
	}
	c.plan.tables = slices.DeleteFunc(c.plan.tables, func(p *plannedCheck) bool {
		gone := d.find(p.table) == nil
		if gone {
			c.end(p, reasonRefused)
			delete(c.states, p)
			delete(c.landings, p.table)
		}
		return gone
	})
	for _, t := range d.Tables {
		p := c.plan.find(t.Table)
		if p == nil {
			p = &plannedCheck{table: t.Table}
			state := &checkState{}
			if t.RowCheck != nil {
				p.check = *t.RowCheck.DeepCopy()
			}
			if p.check.Running != "" {
				p.check.Running, p.check.Percent, p.check.NotChecked = "", 0, reasonCutShort
				state.unwritten = true
			}
			if at := p.check.CheckedAt; at != nil && at.After(c.plan.awakeAt) {
				c.plan.awakeAt = at.Time
			}
			c.plan.tables = append(c.plan.tables, p)
			c.states[p] = state
		}
		p.request = d.CheckRequests[t.Table]
		p.resyncedAt = time.Time{}
		if r := t.Resync; r != nil && r.State == v1alpha1.ResyncDone && r.FinishedAt != nil {
			p.resyncedAt = r.FinishedAt.Time
		}
		reason := uncheckable(d, t)
		p.checkable = reason == ""
		if !p.checkable {
			c.end(p, reason)
		}
	}
}

// adopt has the checks that run answer the requests that came meanwhile, as
// one may wait for a day for a quiet table's next catch-up.
func (c *rowChecks) adopt() {
	for p, state := range c.states {
		if state.cancel != nil && p.requested() {
			p.check.RequestedAt, p.prompt = p.request, true
			state.hurries, state.hurriedAt, state.unwritten = true, time.Time{}, true
		}
	}
}

func (d Destination) find(table cdc.Table) *DestinationTable {
	i := slices.IndexFunc(d.Tables, func(t DestinationTable) bool { return t.Table == table })
	if i < 0 {
		return nil
	}
	return &d.Tables[i]
}

// uncheckable says why a table may not be checked now, if it may not.
func uncheckable(d Destination, t DestinationTable) string {
	request := d.Requests[t.Table]
	switch {
	case t.CopyOnly:
		return reasonRefused
	case t.Resync != nil && t.Resync.State == v1alpha1.ResyncCopying, request != "" && (t.Resync == nil || t.Resync.RequestedAt != request):
		return reasonResynced
	case t.Snapshotting || !t.Copied:
		return reasonCopied
	case t.Stopped:
		return reasonStopped
	case d.Postgres != nil && d.Postgres.Paused:
		return reasonPaused
	}
	return ""
}

// end ends a table's running check, if there is one, without a result.
func (c *rowChecks) end(p *plannedCheck, reason string) {
	if cancel := c.states[p].cancel; cancel != nil {
		cancel(noResult{Reason: reason})
	}
}

// tidy drops the saved copies that are old, or of no difference that was
// confirmed, and notes the partitions of a table that is still being copied,
// so that one dropped before its first check is known.
func (c *rowChecks) tidy(ctx context.Context, d Destination, now time.Time) {
	counting := slices.ContainsFunc(c.plan.tables, func(p *plannedCheck) bool { return p.stage == countingRows })
	for _, p := range c.plan.tables {
		state, t := c.states[p], *d.find(p.table)
		if p.stage != idleCheck || now.Before(state.tryAfter) {
			continue
		}
		if p.check.SavedTable != "" && (p.check.FoundAt == nil || !now.Before(p.check.FoundAt.Add(keepSaved))) {
			p.stage = comparing
			c.running.Go(func() { c.dropSaved(ctx, d, t, p) })
			continue
		}
		copying := t.Snapshotting || !t.Copied
		if !counting && copying && !t.CopyOnly && !state.noted && p.check.Result == "" && p.check.Partitions == "" {
			counting, p.stage = true, countingRows
			c.running.Go(func() { c.notePartitions(ctx, d, t, p) })
		}
	}
}

func (c *rowChecks) dropSaved(ctx context.Context, d Destination, t DestinationTable, p *plannedCheck) {
	w, closeIt, err := c.open(ctx, d, t.Warehouse)
	if err == nil {
		err = w.dropCounted(ctx, t.Warehouse)
		closeIt()
	}
	c.tidied(ctx, p, err, func(*checkState) {
		p.check.SavedTable = ""
		if p.check.Result != v1alpha1.RowCheckDiffers {
			p.check.FoundAt = nil
		}
	})
}

func (c *rowChecks) notePartitions(ctx context.Context, d Destination, t DestinationTable, p *plannedCheck) {
	release, err := c.checker.takeTurn(ctx)
	var partitions rowcount.Partitions
	if err == nil {
		shape, describeErr := c.checker.postgres.describe(ctx, d, t)
		release()
		partitions, err = shape.Partitions, describeErr
	}
	c.tidied(ctx, p, err, func(state *checkState) { state.noted, p.check.Partitions = true, partitions.Note() })
}

func (c *rowChecks) tidied(ctx context.Context, p *plannedCheck, err error, done func(*checkState)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p.stage = idleCheck
	state, ok := c.states[p]
	switch {
	case !ok:
	case err == nil:
		done(state)
		state.unwritten = true
		signal(c.look)
	case ctx.Err() == nil:
		state.tryAfter = c.now().Add(checkAgain)
		c.logger.Warn("could not tidy up a table's row checks", "table", p.table.String(), "error", err.Error())
	}
}

// start starts a table's check.
func (c *rowChecks) start(ctx context.Context, d Destination, p *plannedCheck, now time.Time) {
	t, state := *d.find(p.table), c.states[p]
	requested := p.requested()
	p.stage, p.prompt, state.hurries, state.hurriedAt = countingRows, requested || p.first(), requested, time.Time{}
	p.check.Running, p.check.Percent, p.check.AttemptedAt = v1alpha1.RowCheckCounting, 0, &metav1.Time{Time: now.UTC()}
	if requested {
		p.check.RequestedAt = p.request
	}
	state.unwritten, state.percentAt = true, now
	before, resyncedAt := p.check, p.resyncedAt
	ctx, state.cancel = context.WithCancelCause(ctx)
	c.running.Go(func() {
		err := c.check(ctx, d, t, p, before, resyncedAt)
		c.ended(ctx, d, p, err)
	})
}

// check checks a table, and puts the result into its status.
func (c *rowChecks) check(ctx context.Context, d Destination, t DestinationTable, p *plannedCheck, before v1alpha1.TableRowCheck, resyncedAt time.Time) error {
	count, err := c.checker.countPostgres(ctx, d, t, c.progress(p))
	if err != nil {
		return err
	}
	counted := count.count
	c.update(p, func() {
		p.took = count.took
		if before.Result == "" && before.Partitions == "" {
			p.check.Partitions = counted.Partitions.Note()
		}
	})
	run := &checkRun{
		checker: c.checker, destination: d, table: t, count: count, known: before.Known,
		resyncs: func() string {
			d, _ := c.latest()
			return d.Requests[t.Table]
		},
	}
	// Of a difference that goes on, the copy saved when it was found stays.
	found := before.FoundAt
	run.keepsCopy = before.Result == v1alpha1.RowCheckDiffers && found != nil && (before.SavedTable != "" || !c.now().Before(found.Add(keepSaved)))
	if before.CheckedAt != nil && resyncedAt.After(before.CheckedAt.Time) {
		run.known, run.keepsCopy = 0, false
	}
	run.naming = func(ctx context.Context) error {
		c.update(p, func() {
			p.check.SavedTable = snowflake.CountedTable(t.Warehouse)
			if p.check.Result != v1alpha1.RowCheckDiffers {
				p.check.FoundAt = nil
			}
		})
		return c.write(ctx)
	}
	result, err := c.compare(ctx, p, run)
	if err != nil {
		return err
	}
	if result.difference() != run.known {
		saved := func(result comparison) {
			if run.keepsCopy {
				return
			}
			p.check.SavedTable = ""
			if result.Saved {
				p.check.SavedTable = snowflake.CountedTable(t.Warehouse)
			}
		}
		c.update(p, func() {
			p.stage = countingRows
			p.check.Running, p.check.Percent = v1alpha1.RowCheckConfirming, 0
			saved(result)
		})
		second, err := run.again(ctx, result, c.progress(p))
		if err != nil {
			return err
		}
		c.update(p, func() {
			p.prompt = true
			if state, ok := c.states[p]; ok {
				state.hurries, state.hurriedAt = true, time.Time{}
			}
		})
		if result, err = c.compare(ctx, p, second); err != nil {
			return err
		}
		c.update(p, func() { saved(result) })
	}
	c.update(p, func() { p.check = judge(p.check, result, counted.Partitions, resyncedAt) })
	return nil
}

// update changes a table's plan or status.
func (c *rowChecks) update(p *plannedCheck, change func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	change()
	if state, ok := c.states[p]; ok {
		state.unwritten = true
	}
	signal(c.look)
}

// progress returns how a count says how far it is, by Postgres's own
// estimate of the table's rows.
func (c *rowChecks) progress(p *plannedCheck) func(rows, estimated int64) {
	return func(rows, estimated int64) {
		if estimated <= 0 {
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		state, ok := c.states[p]
		percent := int32(min(rows*100/estimated, 99)) //nolint:gosec // G115: at most 99
		if now := c.now(); ok && percent != p.check.Percent && now.Sub(state.percentAt) >= sayPercent {
			p.check.Percent, state.percentAt, state.unwritten = percent, now, true
		}
	}
}

// compare waits until Snowflake has everything a count of Postgres saw and
// is to be counted, and compares the two. A failure of the moment does not
// waste the count.
func (c *rowChecks) compare(ctx context.Context, p *plannedCheck, run *checkRun) (comparison, error) {
	release := make(chan struct{})
	c.mu.Lock()
	state, ok := c.states[p]
	if !ok {
		c.mu.Unlock()
		return comparison{}, noResult{Reason: reasonRefused}
	}
	state.run, state.release = run, release
	at, landed := c.landings[p.table]
	p.stage, p.landed = waitingToLand, landed && run.ready(at)
	if p.check.Running == v1alpha1.RowCheckCounting {
		p.check.Running, p.check.Percent, state.unwritten = v1alpha1.RowCheckLanding, 0, true
	}
	limit := maxLanding + 2*c.plan.interval
	c.mu.Unlock()
	signal(c.look)

	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-release:
	case <-ctx.Done():
		return comparison{}, context.Cause(ctx)
	case <-timer.C:
		return comparison{}, noResult{Reason: reasonNotLanded}
	}
	select {
	case c.comparing <- struct{}{}:
		defer func() { <-c.comparing }()
	case <-ctx.Done():
		return comparison{}, context.Cause(ctx)
	}
	c.mu.Lock()
	run.landed = c.landings[p.table]
	c.mu.Unlock()
	for try := 1; ; try++ {
		result, err := c.compareOnce(ctx, run)
		var none noResult
		if err == nil || errors.As(err, &none) || ctx.Err() != nil {
			return result, err
		}
		if fault, reason := snowflake.Classify(err); fault != snowflake.Transient {
			return comparison{}, noResult{Reason: reason}
		}
		if try == attempts {
			return comparison{}, err
		}
		run.log().Info("comparing a table's row counts failed for now", "error", err.Error())
		if err := sleep(ctx, c.retry); err != nil {
			return comparison{}, err
		}
	}
}

func (c *rowChecks) compareOnce(ctx context.Context, run *checkRun) (comparison, error) {
	d, _ := c.latest()
	w, closeIt, err := c.open(ctx, d, run.table.Warehouse)
	if err != nil {
		return comparison{}, err
	}
	defer closeIt()
	result, err := run.compare(ctx, w)
	result.At = c.now()
	return result, err
}

// ended ends a table's check: one without a result keeps the last one, and
// says why.
func (c *rowChecks) ended(ctx context.Context, d Destination, p *plannedCheck, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p.stage, p.landed, p.prompt = idleCheck, false, false
	if err == nil {
		p.failures = 0
	} else {
		p.failures++
		reason := reasonForNow
		var none noResult
		switch {
		case errors.As(context.Cause(ctx), &none), errors.As(err, &none):
			reason = none.Reason
		case ctx.Err() != nil:
			reason = reasonCutShort
		}
		p.check.Running, p.check.Percent, p.check.NotChecked = "", 0, reason
		c.logger.Info("a table's row check gave no result", "destination", d.Name, "table", p.table.String(), "reason", reason, "error", err.Error())
	}
	if state, ok := c.states[p]; ok {
		state.cancel(nil)
		state.cancel, state.run, state.release, state.hurries, state.unwritten = nil, nil, nil, false, true
	}
	signal(c.look)
}

// landed takes that a table caught up to a position, and whether the
// warehouse ran for it.
func (c *rowChecks) landed(table cdc.Table, at Position, worked bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if worked {
		c.plan.awakeAt = c.now()
	}
	c.landings[table] = at
	if p := c.plan.find(table); p != nil && p.stage == waitingToLand {
		p.landed = c.states[p].run.ready(at)
	}
	signal(c.look)
}

// paced takes when the destination's tables catch up next.
func (c *rowChecks) paced(next time.Time) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.plan.catchUp = next
}

// hurried is a channel that says some tables are to catch up at once: those
// that hurries names.
func (c *rowChecks) hurried() <-chan struct{} {
	if c == nil {
		return nil
	}
	return c.hurry
}

func (c *rowChecks) hurries(table cdc.Table) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.plan.find(table)
	return p != nil && c.states[p].hurries && p.stage == waitingToLand && !p.landed
}

// write writes the statuses that changed; what cannot be written is tried
// again at the next look.
func (c *rowChecks) write(ctx context.Context) error {
	c.writing.Lock()
	defer c.writing.Unlock()
	c.mu.Lock()
	var progress []Progress
	var written []*checkState
	for _, p := range c.plan.tables {
		if state := c.states[p]; state.unwritten {
			state.unwritten = false
			written = append(written, state)
			progress = append(progress, Progress{Table: p.table, RowCheck: p.check.DeepCopy()})
		}
	}
	c.mu.Unlock()
	if len(progress) == 0 || c.reporter == nil {
		return nil
	}
	d, _ := c.latest()
	err := c.reporter.Report(ctx, d.Name, progress...)
	if err != nil {
		c.logger.Info("could not write the row checks' results", "destination", d.Name, "error", err.Error())
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, state := range written {
			state.unwritten = true
		}
	}
	return err
}
