package sink

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// Destination is a destination as the engine catches its tables up.
type Destination struct {
	// Name is the destination's, which names its consumer group.
	Name string
	// Source is the source's name, its topics' prefix.
	Source string
	Names  snowflake.Names
	// Account signs in as the destination's user, with its role,
	// warehouse, database and schema.
	Account snowflake.Account
	Tables  []DestinationTable
}

// DestinationTable is one of a destination's tables.
type DestinationTable struct {
	Table cdc.Table
	// Warehouse is its warehouse table's name.
	Warehouse string
	// Snapshotting reports whether the source is copying the table's
	// existing rows, while which it is Loading.
	Snapshotting bool
}

// Group is a destination's consumer group, which the sink commits each
// table's position to as a copy, for the agent's lag and the alerts: the
// positions it resumes from are those in Snowflake.
func Group(destination string) string { return provisioning.SinkGroupPrefix + destination }

// Progress is how far a table is, for the destination's status.
type Progress struct {
	Table cdc.Table
	// State is the table's state (v1alpha1.TableCreating and on).
	State string
	// Merged is how many of the warehouse table's rows changed since the
	// table's last progress.
	Merged int64
	// LatestChangeAt is when the latest change merged committed, if one
	// merged since the last progress.
	LatestChangeAt time.Time
	// Message says why the table waits or stopped.
	Message string
	// caughtUp says the table caught up with everything its topic held.
	caughtUp bool
}

// Reporter writes tables' progress into their destination's status.
type Reporter interface {
	Report(ctx context.Context, destination string, progress Progress) error
}

// The engine's defaults.
const (
	// DefaultBatchChanges is the most changes a batch holds, which #219's
	// spike loaded and merged in seconds.
	DefaultBatchChanges = 100_000
	// DefaultBatchBytes is the most bytes of messages a batch holds.
	DefaultBatchBytes = 64 << 20
	// pollTimeout is how long a read waits for a record it knows is there.
	pollTimeout = 30 * time.Second
	// attempts is how often a table's catch-up is tried in a row when it
	// fails for a transient reason.
	attempts = 3
)

// Engine catches destinations' tables up: it reads each table's topic, from
// the position its warehouse table's merges have got to to the end of what
// the source committed, folds its changes into batches, and MERGEs each
// batch with the position it got to, in one transaction.
type Engine struct {
	// Kafka are the options of the clients that read the customer's
	// cluster: its brokers and the sink's credentials.
	Kafka    []kgo.Opt
	Decoder  *Decoder
	Reporter Reporter
	// Metrics, if set, are the tables' metrics.
	Metrics *Metrics
	Logger  *slog.Logger
	// BatchChanges and BatchBytes bound a batch; DefaultBatchChanges and
	// DefaultBatchBytes by default.
	BatchChanges, BatchBytes int
	// Backoff is how long a table waits before it is tried again after a
	// transient failure; a second by default, and longer each time.
	Backoff time.Duration
	// Concurrent is how many tables, of all destinations, catch up at once,
	// each holding a batch; DefaultConcurrent by default. It bounds the
	// sink's memory however many destinations it runs.
	Concurrent int

	// slots holds a token for each table catching up.
	slots     chan struct{}
	slotsOnce sync.Once
	// verified are the columns each warehouse table was made sure to take,
	// by destination and warehouse table.
	verifiedMu sync.Mutex
	verified   map[[2]string]*Table

	// step, in tests, runs after each step of a batch; its error stops the
	// catch-up there, as a sink killed there would stop.
	step func(name string) error
}

// DefaultConcurrent is how many tables catch up at once by default: a
// batch decoded, as text and as the file the sink PUTs, compressed and
// encrypted, takes several times its 64 MiB, and the sink's container has
// 1 GiB.
const DefaultConcurrent = 2

func (e *Engine) verifiedColumns(d Destination, t DestinationTable) *Table {
	e.verifiedMu.Lock()
	defer e.verifiedMu.Unlock()
	return e.verified[[2]string{d.Name, t.Warehouse}]
}

func (e *Engine) verify(d Destination, t DestinationTable, columns *Table) {
	e.verifiedMu.Lock()
	defer e.verifiedMu.Unlock()
	if e.verified == nil {
		e.verified = map[[2]string]*Table{}
	}
	e.verified[[2]string{d.Name, t.Warehouse}] = columns
}

func (e *Engine) forgetColumns(d Destination, t DestinationTable) {
	e.verifiedMu.Lock()
	defer e.verifiedMu.Unlock()
	delete(e.verified, [2]string{d.Name, t.Warehouse})
}

// acquire waits for a table's turn to catch up, and returns its release.
func (e *Engine) acquire(ctx context.Context) (func(), error) {
	e.slotsOnce.Do(func() { e.slots = make(chan struct{}, cmp.Or(e.Concurrent, DefaultConcurrent)) })
	select {
	case e.slots <- struct{}{}:
		return func() { <-e.slots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Run catches a destination's tables up every interval, until ctx ends,
// each time as latest has the destination then, so that the tables it has
// and their snapshots' progress take effect without a restart. Whenever it
// signs in anew, it first aborts the open transactions a killed sink of the
// destination left.
func (e *Engine) Run(ctx context.Context, latest func() (Destination, time.Duration)) {
	var db *sql.DB
	var account snowflake.Account
	name := ""
	defer func() {
		if db != nil {
			_ = db.Close()
		}
		e.Metrics.forget(name)
	}()
	aborted := false
	wait := time.Duration(0)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		d, interval := latest()
		name = d.Name
		e.Metrics.keep(d.Name, d.Tables)
		if db == nil || !sameAccount(account, d.Account) {
			if db != nil {
				_ = db.Close()
			}
			db, account, aborted = snowflake.Open(d.Account), d.Account, false
		}
		if !aborted {
			aborted = e.abortOthers(ctx, db, d)
		}
		started := time.Now()
		if err := e.CatchUp(ctx, db, d); err != nil && ctx.Err() == nil {
			e.logger().Warn("catching up failed", "destination", d.Name, "error", err.Error())
		}
		wait = max(interval-time.Since(started), 0)
	}
}

// sameAccount reports whether two accounts sign in alike.
func sameAccount(a, b snowflake.Account) bool {
	return a.Identifier == b.Identifier && a.User == b.User && a.Role == b.Role && a.Warehouse == b.Warehouse &&
		a.Database == b.Database && a.Schema == b.Schema && a.Key != nil && a.Key.Equal(b.Key)
}

// abortOthers aborts the transactions of the destination user's other
// sessions, and reports whether it did.
func (e *Engine) abortOthers(ctx context.Context, db *sql.DB, d Destination) bool {
	session, err := OpenSession(ctx, db, d.Names)
	if err == nil {
		defer func() { _ = session.Close() }()
		err = session.AbortOthers(ctx)
	}
	if err != nil {
		e.logger().Warn("could not abort the transactions of killed sinks", "destination", d.Name, "error", err.Error())
		return false
	}
	return true
}

// CatchUp catches each of the destination's tables up once. A failure of
// the customer's account stops every table, with what to do; a transient
// one is returned, to be tried again.
func (e *Engine) CatchUp(ctx context.Context, db *sql.DB, d Destination) error {
	session, err := OpenSession(ctx, db, d.Names)
	if err == nil {
		defer func() { _ = session.Close() }()
		err = session.CreateOffsets(ctx)
	}
	if err != nil {
		fault, reason := snowflake.Classify(err)
		for _, t := range d.Tables {
			progress := Progress{Table: t.Table, State: v1alpha1.TableStopped, Message: reason}
			e.Metrics.failed(d.Name, progress, fault)
			if fault != snowflake.Transient {
				e.report(ctx, d, progress)
			}
		}
		if fault != snowflake.Transient {
			return nil
		}
		return err
	}
	if len(d.Tables) == 0 {
		// Listing no topics would list them all.
		return nil
	}
	client, err := kgo.NewClient(e.Kafka...)
	if err != nil {
		return err
	}
	defer client.Close()
	topics := make([]string, len(d.Tables))
	for i, t := range d.Tables {
		topics[i] = cdc.TopicName(d.Source, t.Table)
	}
	kafka, err := listTopics(ctx, kadm.NewClient(client), topics)
	if err != nil {
		return fmt.Errorf("list the topics: %w", err)
	}
	// The columns added to each warehouse table, which its status names,
	// for all of them at once.
	added, err := session.addedColumns(ctx)
	if err != nil {
		return err
	}
	for i, t := range d.Tables {
		release, err := e.acquire(ctx)
		if err != nil {
			return err
		}
		run := &tableRun{engine: e, session: session, admin: kadm.NewClient(client), destination: d, table: t, topic: topics[i], kafka: kafka[topics[i]], added: added[t.Warehouse]}
		run.catchUp(ctx)
		release()
	}
	return nil
}

// topicState is what the catch-up needs of a table's topic.
type topicState struct {
	exists     bool
	id         string
	start, end int64
}

// listTopics returns the topics' IDs, first offsets and the ends of what
// the source committed.
func listTopics(ctx context.Context, admin *kadm.Client, topics []string) (map[string]topicState, error) {
	metadata, err := admin.Metadata(ctx, topics...)
	if err != nil {
		return nil, err
	}
	starts, err := admin.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	ends, err := admin.ListCommittedOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	states := map[string]topicState{}
	for _, topic := range topics {
		detail, ok := metadata.Topics[topic]
		start, okStart := starts.Lookup(topic, 0)
		end, okEnd := ends.Lookup(topic, 0)
		if !ok || detail.Err != nil || !okStart || !okEnd || start.Err != nil || end.Err != nil {
			continue
		}
		states[topic] = topicState{exists: true, id: hex.EncodeToString(detail.ID[:]), start: start.Offset, end: end.Offset}
	}
	return states, nil
}

// tableRun is one catch-up of one table.
type tableRun struct {
	engine      *Engine
	session     *Session
	admin       *kadm.Client
	destination Destination
	table       DestinationTable
	topic       string
	kafka       topicState

	position Position
	// merged says whether the table's changes have merged before.
	merged bool
	// added are the columns the sink added to the warehouse table after
	// creating it.
	added []string
	// columns are the columns the warehouse table takes, as the batch
	// that last made sure of them has them.
	columns  *Table
	progress Progress
}

// catchUp catches the table up, trying again after a transient failure,
// and reports how far it got.
func (r *tableRun) catchUp(ctx context.Context) {
	backoff := cmp.Or(r.engine.Backoff, time.Second)
	for attempt := 1; ; attempt++ {
		r.progress = Progress{Table: r.table.Table}
		err := r.attempt(ctx)
		if err != nil {
			// The warehouse table may not be as the sink thought.
			r.columns = nil
			r.engine.forgetColumns(r.destination, r.table)
		}
		if err == nil || ctx.Err() != nil || errors.Is(err, errStepped) {
			return
		}
		fault, reason := snowflake.Classify(err)
		for _, cannot := range []error{ErrUndecodable, ErrCannotEvolve} {
			if errors.Is(err, cannot) {
				fault, reason = snowflake.TableFault, sentence(strings.ReplaceAll(err.Error(), cannot.Error()+": ", ""))
			}
		}
		r.engine.Metrics.failed(r.destination.Name, r.progress, fault)
		if fault != snowflake.Transient {
			r.progress.State, r.progress.Message = v1alpha1.TableStopped, reason
			r.engine.report(ctx, r.destination, r.progress)
			return
		}
		r.engine.logger().Warn("catching a table up failed", "destination", r.destination.Name, "table", r.table.Table.String(), "attempt", attempt, "error", err.Error())
		if attempt == attempts {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 4
	}
}

// errStepped stops a catch-up at a test's step.
var errStepped = errors.New("stopped at a step")

// attempt catches the table up once, from its position in Snowflake.
func (r *tableRun) attempt(ctx context.Context) error {
	if !r.kafka.exists {
		r.progress.State, r.progress.Message = v1alpha1.TablePending, fmt.Sprintf("Waiting for the source's topic %s.", r.topic)
		r.engine.report(ctx, r.destination, r.progress)
		return nil
	}
	position, found, err := r.session.Position(ctx, r.table.Warehouse)
	if err != nil {
		return err
	}
	r.position, r.merged = position, found
	if stopped := r.positionProblem(found); stopped != "" {
		r.progress.State, r.progress.Message = v1alpha1.TableStopped, stopped
		r.engine.report(ctx, r.destination, r.progress)
		return nil
	}
	if !found {
		r.position = Position{Topic: r.topic, TopicID: r.kafka.id, Next: 0, TruncatedAt: -1}
	} else {
		// Said while the table catches up, as each merge reports.
		r.progress.Message = addedNote(r.added)
	}
	if r.position.Next < r.kafka.end {
		if err := r.read(ctx); err != nil {
			return err
		}
	}
	r.engine.copyPosition(ctx, r.admin, r.destination, r.topic, r.kafka.end)
	r.progress.State, r.progress.caughtUp = r.state(), true
	if !r.merged {
		r.progress.Message = "Waiting for the table's first change."
	} else {
		r.progress.Message = addedNote(r.added)
	}
	r.engine.report(ctx, r.destination, r.progress)
	return nil
}

// positionProblem says why the table cannot catch up from its position, if
// it cannot: its changes are no longer all in its topic.
func (r *tableRun) positionProblem(found bool) string {
	switch {
	case found && r.position.TopicID != r.kafka.id:
		return fmt.Sprintf("The source's topic %s was made again, as when the table was removed from the source and added back, so it no longer holds the changes the warehouse table has merged: resync the table.", r.topic)
	case !found && r.kafka.start > 0:
		return fmt.Sprintf("The source's topic %s no longer holds the table's first changes, which its retention dropped: resync the table.", r.topic)
	case found && r.position.Next < r.kafka.start:
		return fmt.Sprintf("The table fell behind the source's topic %s, whose retention dropped its changes from offset %d to %d: resync the table.", r.topic, r.position.Next, r.kafka.start)
	}
	return ""
}

// state is the table's state once its changes merged, or Pending before
// the first.
func (r *tableRun) state() string {
	switch {
	case !r.merged:
		return v1alpha1.TablePending
	case r.table.Snapshotting:
		return v1alpha1.TableLoading
	}
	return v1alpha1.TableMerging
}

// read reads the table's topic from its position to the end the source
// had committed, with the transactions' markers, which take offsets too,
// and merges its changes batch by batch.
func (r *tableRun) read(ctx context.Context) error {
	client, err := kgo.NewClient(append(append([]kgo.Opt{}, r.engine.Kafka...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{r.topic: {0: kgo.NewOffset().At(r.position.Next)}}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.KeepControlRecords())...)
	if err != nil {
		return err
	}
	defer client.Close()
	maxChanges, maxBytes := cmp.Or(r.engine.BatchChanges, DefaultBatchChanges), cmp.Or(r.engine.BatchBytes, DefaultBatchBytes)
	var batch []Change
	size := 0
	for consumed := r.position.Next; consumed < r.kafka.end; {
		pollCtx, cancel := context.WithTimeout(ctx, pollTimeout)
		fetches := client.PollFetches(pollCtx)
		stalled := pollCtx.Err() != nil
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if stalled {
			return fmt.Errorf("the topic %s gave no records after offset %d within %s, though it has them to %d", r.topic, consumed, pollTimeout, r.kafka.end)
		}
		if err := fetches.Err(); err != nil {
			return fmt.Errorf("read the topic %s: %w", r.topic, err)
		}
		for _, record := range fetches.Records() {
			if record.Offset < consumed || record.Offset >= r.kafka.end {
				continue
			}
			consumed = record.Offset + 1
			if record.Attrs.IsControl() {
				continue
			}
			change, ok, err := r.engine.Decoder.Decode(ctx, record.Offset, record.Key, record.Value)
			if err != nil {
				// The changes before it land, and the table resumes from
				// it; if they do not, they are tried again first.
				if flushErr := r.flush(ctx, batch, record.Offset); flushErr != nil {
					return flushErr
				}
				return err
			}
			if !ok {
				continue
			}
			if change.Op == OpTruncate {
				if err := r.flush(ctx, batch, record.Offset); err != nil {
					return err
				}
				batch, size = nil, 0
				if err := r.truncate(ctx, change); err != nil {
					return err
				}
				continue
			}
			if len(batch) > 0 && (len(batch) >= maxChanges || size >= maxBytes || !batch[0].Table.SameColumns(change.Table)) {
				if err := r.flush(ctx, batch, record.Offset); err != nil {
					return err
				}
				batch, size = nil, 0
			}
			batch, size = append(batch, change), size+len(record.Value)
		}
	}
	if len(batch) == 0 && r.merged && r.kafka.end > r.position.Next {
		// Only the transactions' markers, or aborted ones' changes, since
		// the position: it moves past them, so that the topic's retention
		// does not seem to have dropped changes once it drops them.
		position := r.position
		position.Next = r.kafka.end
		if err := r.session.Record(ctx, r.table.Warehouse, position); err != nil {
			return err
		}
		r.position = position
		return nil
	}
	return r.flush(ctx, batch, r.kafka.end)
}

// flush merges a batch, recording the position as to, the offset of the
// first record after it. A batch without changes, of only the
// transactions' markers, is not worth a transaction.
func (r *tableRun) flush(ctx context.Context, batch []Change, to int64) error {
	if len(batch) == 0 {
		return nil
	}
	table := batch[0].Table
	if r.columns == nil || !r.columns.SameColumns(table) {
		if err := r.takeColumns(ctx, table); err != nil {
			return err
		}
		if err := r.engine.stepped("evolved"); err != nil {
			return err
		}
	}
	rows, err := Fold(table, batch)
	if changeErr := (*ChangeError)(nil); errors.As(err, &changeErr) {
		// The changes before it land, as with one that cannot be decoded.
		before := slices.IndexFunc(batch, func(c Change) bool { return c.Offset >= changeErr.Offset })
		if flushErr := r.flush(ctx, batch[:before], changeErr.Offset); flushErr != nil {
			return flushErr
		}
		return fmt.Errorf("%w: %w", ErrUndecodable, err)
	}
	if err != nil {
		return err
	}
	if err := r.session.Load(ctx, table, rows); err != nil {
		return err
	}
	if err := r.engine.stepped("loaded"); err != nil {
		return err
	}
	to = max(to, r.position.Next)
	position := r.position
	position.Next = to
	merged, err := r.session.Merge(ctx, r.table.Warehouse, table, position)
	if err != nil {
		return err
	}
	r.position, r.merged = position, true
	if err := r.engine.stepped("merged"); err != nil {
		return err
	}
	r.engine.copyPosition(ctx, r.admin, r.destination, r.topic, to)
	if err := r.engine.stepped("copied"); err != nil {
		return err
	}
	r.recordMerge(ctx, merged, batch[len(batch)-1].CommittedAt)
	return r.engine.stepped("reported")
}

// takeColumns makes sure the warehouse table takes a batch's columns: it
// creates the table on its first change, and changes it as its source
// table's columns change (docs/snowflake.md, Changing tables). Columns it
// made sure of once it takes again without asking Snowflake, until a
// catch-up of the table fails.
func (r *tableRun) takeColumns(ctx context.Context, table *Table) error {
	if verified := r.engine.verifiedColumns(r.destination, r.table); verified != nil && verified.SameColumns(table) {
		r.columns = table
		return nil
	}
	exists, err := r.session.exists(ctx, r.table.Warehouse)
	if err != nil {
		return err
	}
	if !exists {
		if !r.merged {
			r.engine.report(ctx, r.destination, Progress{Table: r.table.Table, State: v1alpha1.TableCreating})
		}
		if err := r.session.CreateTable(ctx, r.table.Warehouse, table); err != nil {
			return err
		}
	}
	// A table just created is checked too, which proves the type mapping
	// reads back as it wrote.
	warehouse, err := r.session.Evolve(ctx, r.table.Warehouse, table)
	if err != nil {
		return err
	}
	if added := slices.DeleteFunc(slices.Clone(warehouse.added), func(c string) bool { return slices.Contains(r.added, c) }); len(added) > 0 {
		r.engine.logger().Info("added columns to a warehouse table", "destination", r.destination.Name, "table", r.table.Warehouse, "columns", added)
	}
	r.added, r.columns = warehouse.added, table
	r.progress.Message = addedNote(r.added)
	r.engine.verify(r.destination, r.table, table)
	return nil
}

// truncate marks every row of the warehouse table deleted that a truncate
// deleted, with the position after it.
func (r *tableRun) truncate(ctx context.Context, change Change) error {
	position := r.position
	position.Next = max(change.Offset+1, r.position.Next)
	// The warehouse table may not exist yet: none of the table's changes
	// merged, only truncates. Then it holds none of the table's rows.
	exists := r.columns != nil
	if !exists && r.merged {
		var err error
		if exists, err = r.session.exists(ctx, r.table.Warehouse); err != nil {
			return err
		}
	}
	var marked int64
	var err error
	if exists {
		marked, err = r.session.Truncate(ctx, r.table.Warehouse, change.Offset, change.CommittedAt, position)
	}
	position.TruncatedAt = max(position.TruncatedAt, change.Offset)
	if !exists {
		err = r.session.Record(ctx, r.table.Warehouse, position)
	}
	if err != nil {
		return err
	}
	r.position, r.merged = position, true
	r.engine.copyPosition(ctx, r.admin, r.destination, r.topic, position.Next)
	r.recordMerge(ctx, marked, change.CommittedAt)
	return nil
}

// recordMerge adds a merge to the table's progress, and reports it, so that
// a long catch-up shows how far it is.
func (r *tableRun) recordMerge(ctx context.Context, merged int64, committedAt time.Time) {
	r.progress.Merged += merged
	if committedAt.After(r.progress.LatestChangeAt) {
		r.progress.LatestChangeAt = committedAt
	}
	r.progress.State = r.state()
	r.engine.report(ctx, r.destination, r.progress)
	r.progress.Merged, r.progress.LatestChangeAt = 0, time.Time{}
}

// copyPosition commits a table's position to the destination's consumer
// group, as a copy for the lag and the alerts; a failure only delays it.
func (e *Engine) copyPosition(ctx context.Context, admin *kadm.Client, d Destination, topic string, next int64) {
	var offsets kadm.Offsets
	offsets.Add(kadm.Offset{Topic: topic, Partition: 0, At: next, LeaderEpoch: -1})
	responses, err := admin.CommitOffsets(ctx, Group(d.Name), offsets)
	if err == nil {
		err = responses.Error()
	}
	if err != nil {
		e.logger().Info("could not copy a table's position to its consumer group", "destination", d.Name, "topic", topic, "error", err.Error())
	}
}

func (e *Engine) report(ctx context.Context, d Destination, progress Progress) {
	e.Metrics.observe(d.Name, progress)
	if e.Reporter == nil {
		return
	}
	if err := e.Reporter.Report(ctx, d.Name, progress); err != nil {
		e.logger().Info("could not report a table's progress", "destination", d.Name, "table", progress.Table.String(), "error", err.Error())
	}
}

func (e *Engine) stepped(name string) error {
	if e.step == nil {
		return nil
	}
	if err := e.step(name); err != nil {
		return fmt.Errorf("%w %s: %w", errStepped, name, err)
	}
	return nil
}

func (e *Engine) logger() *slog.Logger {
	if e.Logger != nil {
		return e.Logger
	}
	return slog.Default()
}

// sentence makes an error's message a sentence, for a table's status.
func sentence(message string) string {
	if message == "" {
		return message
	}
	r, size := utf8.DecodeRuneInString(message)
	return string(unicode.ToUpper(r)) + strings.TrimSuffix(message[size:], ".") + "."
}
