package sink

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// tableCatchUp is one catch-up of one of a destination's tables, with its
// resync (docs/snowflake.md, Resyncing a table): it starts a resync asked
// for, catches the warehouse table up, then the resync's copy, replaces the
// warehouse table's rows once the copy is done, and reports the resync as
// its rows in Snowflake then say.
type tableCatchUp struct {
	engine      *Engine
	session     *Session
	admin       *kadm.Client
	destination Destination
	table       DestinationTable
	topic       string
	kafka       topicState
	added       []string
}

// run runs the catch-up; resyncs only, all but the warehouse table's own
// catch-up, unless it starts in place. The warehouse table catches up even
// when the resync's first steps fail, which the next catch-up tries again.
func (c *tableCatchUp) run(ctx context.Context, full bool) error {
	t := c.table
	var stopped *copyStop
	live, attempt, err := c.prepare(ctx)
	if err != nil {
		if full && !t.CopyOnly {
			c.tableRun().catchUp(ctx)
		}
		return err
	}

	if !t.CopyOnly && (full || live.startingInPlace()) {
		run := c.tableRun()
		run.inPlace = live.startingInPlace()
		run.resyncing = attempt != nil && attempt.Failed == ""
		run.catchUp(ctx)
		if live.startingInPlace() {
			key := resyncKey(c.destination.Name, startKey(live.from()))
			switch reason := t.Scan.failed(key); {
			case reason != "":
				err = c.session.failResync(ctx, t.Warehouse, reason)
			case t.Scan.done(key) && run.caughtUp:
				err = c.session.finishInPlace(ctx, t.Warehouse, live.from())
			}
			if err != nil {
				return err
			}
		}
	}

	if attempt != nil && attempt.Failed == "" {
		key := resyncKey(c.destination.Name, attempt.attempt())
		if t.CopyOnly && !requestedSince(attempt.Request, t.MissedChangesSince) {
			if err := c.session.failResync(ctx, attempt.Table, "The source stopped syncing the table while the resync ran, so its copy misses the changes made meanwhile, such as deletes: resync the table again."); err != nil {
				return err
			}
		} else if reason := t.Scan.failed(key); reason != "" {
			if err := c.session.failResync(ctx, attempt.Table, reason); err != nil {
				return err
			}
		} else {
			run := c.tableRun()
			run.target, run.copy = attempt.Table, attempt
			run.catchUp(ctx)
			stopped = run.stopped
			if r := t.Resync; stopped == nil && !run.caughtUp && r != nil && r.State == v1alpha1.ResyncCopying && r.Attempt == attempt.attempt() && r.StoppedAt != nil {
				stopped = &copyStop{reason: r.Message, at: r.StoppedAt}
			}
			if run.caughtUp && t.Scan.done(key) {
				if err := c.finish(ctx); err != nil {
					return err
				}
			}
		}
	}

	if live, attempt, err = c.session.resyncRows(ctx, t.Warehouse); err != nil {
		return err
	}
	if status := resyncStatus(live, attempt, t.Scan, c.destination.Name, stopped); status != nil {
		c.engine.report(ctx, c.destination, Progress{Table: t.Table, Resync: status, resyncOnly: true})
	}
	return nil
}

// prepare starts a resync asked for, and returns the table's rows and its
// attempt's as they then are.
func (c *tableCatchUp) prepare(ctx context.Context) (live, attempt *offsetsRow, err error) {
	if live, attempt, err = c.session.resyncRows(ctx, c.table.Warehouse); err != nil {
		return nil, nil, err
	}
	if err := c.start(ctx, live, attempt); err != nil {
		return nil, nil, err
	}
	return c.session.resyncRows(ctx, c.table.Warehouse)
}

func resyncKey(destination, attempt string) string { return destination + "/" + attempt }

// requestedSince reports whether a resync request was made at or after a
// time; one asked for earlier, of a table that missed changes since, would
// copy changes from before it missed them.
func requestedSince(request string, since time.Time) bool {
	at, err := time.Parse(time.RFC3339Nano, request)
	return err == nil && !at.Before(since)
}

func (c *tableCatchUp) tableRun() *tableRun {
	return &tableRun{
		engine: c.engine, session: c.session, admin: c.admin, destination: c.destination, table: c.table,
		topic: c.topic, kafka: c.kafka, added: c.added, target: c.table.Warehouse,
	}
}

// start starts a resync attempt asked for and not yet started, done or
// failed. A Postgres table with no position whose topic no longer holds the
// source's first copy of its rows starts in place, or, its warehouse table
// existing, as one taken over from an earlier destination, resyncs into a
// copy. A Postgres table's attempt starts at the topic's end, where the
// source copies the table again; a custom source's topic's where its first
// load does, as its copy reads the topic again.
func (c *tableCatchUp) start(ctx context.Context, live, attempt *offsetsRow) error {
	t := c.table
	if !c.kafka.exists || c.kafka.err != nil {
		// A partition whose offsets were not listed would start at none.
		return c.kafka.err
	}
	request := c.destination.Requests[t.Table]
	if request == "" || (live != nil && live.Request == request) || (attempt != nil && attempt.Request == request) ||
		t.CopyOnly && !requestedSince(request, t.MissedChangesSince) {
		request = ""
	}
	if request == "" && live == nil && attempt == nil && c.kafka.started() && !t.CopyOnly && !c.destination.Custom {
		exists, err := c.session.exists(ctx, t.Warehouse)
		if err != nil {
			return err
		}
		if !exists {
			c.engine.logger().Info("a table starts in place, as its topic no longer holds its first copy", "destination", c.destination.Name, "table", t.Table.String())
			return c.session.startInPlace(ctx, t.Warehouse, c.topic, c.kafka)
		}
		request = v1alpha1.ResyncStart
	}
	if request == "" {
		return nil
	}
	id := newAttempt()
	from := c.kafka.ends()
	if c.destination.Custom {
		from = startOffsets(c.destination, t, c.kafka)
	}
	c.engine.logger().Info("a resync starts", "destination", c.destination.Name, "table", t.Table.String(), "request", request, "attempt", id, "from", from)
	if err := c.session.startAttempt(ctx, t.Warehouse, request, id, c.topic, c.kafka, from); err != nil {
		return fmt.Errorf("start the resync: %w", err)
	}
	return c.session.dropOrphanCopies(ctx)
}

// failReplace fails the attempt whose replace failed with a fault of the
// table, which trying again would not put right, saying so and which
// columns it made anew, as they are empty until a resync is done; another
// failure is returned, to be tried again.
func (c *tableCatchUp) failReplace(ctx context.Context, attempt *offsetsRow, remade []string, err error) error {
	fault, reason := snowflake.Classify(err)
	if fault != snowflake.TableFault {
		return err
	}
	message := "The copy could not replace the warehouse table's rows: " + strings.TrimSuffix(reason, ".") + "."
	if len(remade) > 0 {
		message += fmt.Sprintf(" The columns %s changed type and were made anew, so they are empty until a resync is done.", strings.Join(remade, ", "))
	}
	return errors.Join(err, c.session.failResync(ctx, attempt.Table, message))
}

// finish replaces the warehouse table's rows with its done copy's, once the
// copy is not behind the table, which another sink may have moved on: then
// it waits for the next catch-up. The table takes the copy's columns first.
func (c *tableCatchUp) finish(ctx context.Context) error {
	t := c.table
	live, attempt, err := c.session.resyncRows(ctx, t.Warehouse)
	if err != nil || attempt == nil || attempt.Failed != "" {
		return err
	}
	if live != nil && live.Position.TopicID == attempt.Position.TopicID && attempt.behind(live) {
		return nil
	}
	copied, found, err := c.session.shape(ctx, attempt.Table)
	if err != nil {
		return err
	}
	if found {
		// A copy made by a sink of an earlier version lacks it.
		if copied, err = c.session.withPartitionColumn(ctx, copied); err != nil {
			return err
		}
	}
	// The warehouse table takes the copy's columns, with their comments.
	c.engine.forgetPrepared(c.destination, t.Warehouse)
	var from *warehouseTable
	var remade []string
	switch {
	case found:
		var failure resyncFailure
		if err := c.session.checkPolicies(ctx, t.Warehouse, copied); errors.As(err, &failure) {
			return c.session.failResync(ctx, attempt.Table, failure.reason)
		} else if err != nil {
			return err
		}
		if remade, err = c.session.alignColumns(ctx, t.Warehouse, copied); err != nil {
			return c.failReplace(ctx, attempt, remade, err)
		}
		from = &copied
	case attempt.Merged:
		return c.session.failResync(ctx, attempt.Table, fmt.Sprintf("The resync's copy %s is gone, though rows merged into it: resync the table again.", attempt.Table))
	}
	replaced, err := c.session.replace(ctx, t.Warehouse, attempt, from)
	if err != nil {
		return c.failReplace(ctx, attempt, remade, err)
	}
	if !replaced {
		return nil
	}
	c.engine.logger().Info("a resync replaced a warehouse table's rows", "destination", c.destination.Name, "table", t.Table.String(), "attempt", attempt.attempt())
	c.engine.forgetColumns(c.destination, t.Warehouse)
	c.engine.forgetColumns(c.destination, attempt.Table)
	if _, err := c.session.conn.ExecContext(ctx, "DROP TABLE IF EXISTS "+snowflake.Identifier(attempt.Table)); err != nil {
		// A copy no row names is dropped at the next attempt's start.
		c.engine.logger().Info("could not drop a resync's copy", "destination", c.destination.Name, "copy", attempt.Table, "error", err.Error())
	}
	return nil
}
