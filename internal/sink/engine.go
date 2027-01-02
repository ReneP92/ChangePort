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
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"golang.org/x/sync/semaphore"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// Destination is a destination as the engine catches its tables up.
type Destination struct {
	// Name is the destination's, which names its consumer group.
	Name string
	// Source is the source's name: a Postgres source's, its topics'
	// prefix, or a custom source's.
	Source string
	// Custom says the source is a custom source, whose tables are its
	// topics (docs/custom-sources.md, Landing in Snowflake).
	Custom bool
	Names  snowflake.Names
	// Account signs in as the destination's user, with its role,
	// warehouse, database and schema.
	Account snowflake.Account
	Tables  []DestinationTable
	// Requests are the tables' resync requests, by table (docs/snowflake.md,
	// Resyncing a table).
	Requests map[cdc.Table]string
	// CheckRequests are the tables' last requests of a row check, by table
	// (docs/snowflake.md, Row counts).
	CheckRequests map[cdc.Table]string
	// Postgres is the source's database, if the source is a Postgres one, for
	// the checks of its tables' rows.
	Postgres *SourceDatabase
	// Streaming says each table catches up as its changes arrive, rather
	// than at the destination's pace.
	Streaming bool
	// Attention changes when the destination's checks ran again because an
	// admin asked, or changed the destination: what stopped its tables may
	// be put right.
	Attention string
}

// DestinationTable is one of a destination's tables.
type DestinationTable struct {
	Table cdc.Table
	// Warehouse is its warehouse table's name.
	Warehouse string
	// Snapshotting reports whether the source is copying the table's
	// existing rows for the first time, while which it is Loading.
	Snapshotting bool
	// CopyOnly says only the table's resync runs: the destination
	// controller refused the table, as it missed changes since
	// MissedChangesSince, until a resync asked for since is done.
	CopyOnly           bool
	MissedChangesSince time.Time
	// Scan is the source's snapshot of the table, for its resyncs.
	Scan Scan
	// Copied says a snapshot has copied the table's existing rows in full
	// once.
	Copied bool
	// RowCheck is the table's row check as its status last had it, which a
	// starting sink goes on from.
	RowCheck *v1alpha1.TableRowCheck
	// Stopped says the table's status has it stopped, which its metrics
	// say from the start, until a catch-up says otherwise.
	Stopped bool
	// JoinedAt is, of a custom source's topic, each partition's offset when
	// the topic joined the source, by partition: what the source wrote
	// starts there, and so do the table's first load and its resyncs, or at
	// the partition's start if it is later.
	JoinedAt []int64
	// Resync is the table's resync as its status last had it: a pass that
	// fails for now keeps its copy's stop, and its rows are not checked
	// while it runs.
	Resync *v1alpha1.TableResync
	// Skips are the messages of the table's topic every read skips, as an
	// admin chose.
	Skips []v1alpha1.MessagePlace
	// Resume says the table stopped at a message it now skips, so that it
	// catches up at once rather than at the destination's pace.
	Resume bool
}

// skips reports whether the table skips the message at a place of its
// topic, of ID topicID.
func (t DestinationTable) skips(topicID string, partition int32, offset int64) bool {
	return slices.ContainsFunc(t.Skips, func(skip v1alpha1.MessagePlace) bool {
		return skip.TopicID == topicID && skip.Partition == partition && skip.Offset == offset
	})
}

// retentionDays is the Time Travel of the destination's warehouse tables: a
// day in batch, and none while streaming, whose many merges would each keep
// what they replaced.
func (d Destination) retentionDays() int {
	if d.Streaming {
		return 0
	}
	return 1
}

// topic is a table's topic.
func (d Destination) topic(t DestinationTable) string { return cdc.SourceTopic(d.Source, t.Table) }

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
	// StoppedAt is the message the table stopped at, if it stopped at one
	// that cannot land, which an admin may skip.
	StoppedAt *v1alpha1.MessagePlace
	// Resync is the table's resync, as its rows in Snowflake say; a
	// progress of only it changes nothing else of the table's status.
	Resync     *v1alpha1.TableResync
	resyncOnly bool
	// RowCheck is the table's row check; a progress with one changes nothing
	// else of the table's status.
	RowCheck *v1alpha1.TableRowCheck
	// caughtUp says the table caught up with everything its topic held.
	caughtUp bool
}

// Reporter writes tables' progress into their destination's status.
type Reporter interface {
	Report(ctx context.Context, destination string, progress ...Progress) error
}

// The engine's defaults.
const (
	// DefaultBatchChanges is the most changes a batch holds, which CHA-89's
	// spike loaded and merged in seconds.
	DefaultBatchChanges = 100_000
	// DefaultBatchBytes is the most bytes of messages a batch holds.
	DefaultBatchBytes = 64 << 20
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
	// PollTimeout is how long a read waits for a record it knows is there;
	// 30 seconds by default.
	PollTimeout time.Duration
	// Concurrent is how many tables, of all destinations, catch up at once,
	// each holding a batch; DefaultConcurrent by default. It bounds the
	// sink's memory however many destinations it runs.
	Concurrent int
	// StreamingBytes bounds the changes the tables of all streaming
	// destinations hold at once; DefaultStreamingBytes by default.
	StreamingBytes int64
	// Checker, if set, reaches the Postgres sources' databases, for the
	// checks of their tables' rows.
	Checker *cdc.Checker

	// rowChecks are the running destinations' checks, by destination, which
	// share one checker.
	checksMu  sync.Mutex
	rowChecks map[string]*rowChecks
	checker   *checker

	// streamingMemory hands StreamingBytes out.
	streamingMemory     *semaphore.Weighted
	streamingMemoryOnce sync.Once
	// paced are the streaming destinations' reporters, by destination.
	pacedMu sync.Mutex
	paced   map[string]*pacedReporter

	// slots holds a token for each table catching up.
	slots     chan struct{}
	slotsOnce sync.Once
	// knownMu guards what the engine knows of Snowflake's side, which saves
	// asking at every catch-up, by destination and warehouse table, the
	// destination as its offsets tables name it, which one made again under
	// its name does not share: verified
	// are the columns each warehouse table was made sure to take, prepared
	// the tables Session.prepare made ready; and by destination, delivered
	// are the warehouse tables it had when the others' resyncs were
	// forgotten.
	knownMu   sync.Mutex
	verified  map[[2]string]*Table
	prepared  map[[2]string]preparedTable
	delivered map[string][]string
	// held are the locks of the warehouse tables (holdTable).
	held map[[2]string]*sync.Mutex

	// step, in tests, runs after each step of a batch; its error stops the
	// catch-up there, as a sink killed there would stop.
	step func(name string) error
	// keepOthers, in tests sharing one Snowflake user, keeps Run from
	// aborting the user's other transactions, which are the other tests'.
	keepOthers bool
}

// DefaultConcurrent is how many tables catch up at once by default: a
// batch decoded and as text takes several times its 64 MiB, and the sink's
// container has 1 GiB.
const DefaultConcurrent = 2

func (e *Engine) verifiedColumns(d Destination, warehouseTable string) *Table {
	e.knownMu.Lock()
	defer e.knownMu.Unlock()
	return e.verified[[2]string{d.Names.OffsetsPrefix, warehouseTable}]
}

func (e *Engine) verify(d Destination, warehouseTable string, columns *Table) {
	e.knownMu.Lock()
	defer e.knownMu.Unlock()
	if e.verified == nil {
		e.verified = map[[2]string]*Table{}
	}
	e.verified[[2]string{d.Names.OffsetsPrefix, warehouseTable}] = columns
}

func (e *Engine) forgetColumns(d Destination, warehouseTable string) {
	e.knownMu.Lock()
	defer e.knownMu.Unlock()
	delete(e.verified, [2]string{d.Names.OffsetsPrefix, warehouseTable})
}

// preparedTable is a warehouse table made ready: the Time Travel it was
// given, and the columns the sink added to it after creating it.
type preparedTable struct {
	retentionDays int
	added         []string
}

// prepare has the session work on one of the destination's warehouse
// tables, which it makes ready unless it is, and returns the columns the
// sink added to it after creating it.
func (e *Engine) prepare(ctx context.Context, session *Session, d Destination, warehouseTable string) ([]string, error) {
	session.take(d.Names, warehouseTable, d.retentionDays())
	session.hold = func() func() { return e.holdTable(d, warehouseTable) }
	if known, ok := e.preparedTable(d, warehouseTable); ok && known.retentionDays == d.retentionDays() {
		return known.added, nil
	}
	added, err := session.prepare(ctx)
	if err != nil {
		return nil, err
	}
	e.remember(d, warehouseTable, added)
	return added, nil
}

// holdTable waits until none of the engine's sessions changes a warehouse
// table, and keeps them from it until released: Snowflake may fail to clone
// a table without Time Travel while it changes. Another sink, as during a
// rollout, does not wait.
func (e *Engine) holdTable(d Destination, warehouseTable string) (release func()) {
	key := [2]string{d.Names.OffsetsPrefix, warehouseTable}
	e.knownMu.Lock()
	if e.held == nil {
		e.held = map[[2]string]*sync.Mutex{}
	}
	lock, ok := e.held[key]
	if !ok {
		lock = &sync.Mutex{}
		e.held[key] = lock
	}
	e.knownMu.Unlock()
	lock.Lock()
	return lock.Unlock
}

func (e *Engine) preparedTable(d Destination, warehouseTable string) (preparedTable, bool) {
	e.knownMu.Lock()
	defer e.knownMu.Unlock()
	known, ok := e.prepared[[2]string{d.Names.OffsetsPrefix, warehouseTable}]
	return known, ok
}

func (e *Engine) remember(d Destination, warehouseTable string, added []string) {
	e.knownMu.Lock()
	defer e.knownMu.Unlock()
	if e.prepared == nil {
		e.prepared = map[[2]string]preparedTable{}
	}
	e.prepared[[2]string{d.Names.OffsetsPrefix, warehouseTable}] = preparedTable{retentionDays: d.retentionDays(), added: added}
}

// forgetPrepared has the next catch-up make a warehouse table ready anew,
// as after one that failed: the table may not be as the engine thought.
func (e *Engine) forgetPrepared(d Destination, warehouseTable string) {
	e.knownMu.Lock()
	defer e.knownMu.Unlock()
	delete(e.prepared, [2]string{d.Names.OffsetsPrefix, warehouseTable})
}

// forgetUndelivered forgets the resyncs of the warehouse tables the
// destination no longer delivers, once for each set of tables it has.
func (e *Engine) forgetUndelivered(ctx context.Context, session *Session, d Destination) error {
	tables := make([]string, len(d.Tables))
	for i, t := range d.Tables {
		tables[i] = t.Warehouse
	}
	slices.Sort(tables)
	e.knownMu.Lock()
	done, ok := e.delivered[d.Names.OffsetsPrefix]
	e.knownMu.Unlock()
	if ok && slices.Equal(done, tables) {
		return nil
	}
	if err := session.forgetUndelivered(ctx, d.Names, tables); err != nil {
		return err
	}
	e.knownMu.Lock()
	defer e.knownMu.Unlock()
	if e.delivered == nil {
		e.delivered = map[string][]string{}
	}
	e.delivered[d.Names.OffsetsPrefix] = tables
	return nil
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

// Run catches a destination's tables up until ctx ends, at its pace or, while
// it streams, as their changes arrive. Each mode finishes what is under way
// before the other begins. Woken, it takes the destination as latest then
// has it.
func (e *Engine) Run(ctx context.Context, latest func() (Destination, time.Duration), wake <-chan struct{}) {
	d, _ := latest()
	defer e.Metrics.forget(d.Name)
	defer e.checkRows(ctx, latest)()
	for ctx.Err() == nil {
		if d, _ := latest(); d.Streaming {
			e.runStreaming(ctx, latest, wake)
		} else {
			e.runBatch(ctx, latest, wake)
		}
	}
}

// runBatch catches a destination's tables up at once and then every
// interval, until ctx ends or the destination streams, each time as latest
// has the destination then, so that the tables it has and their snapshots'
// progress take effect without a restart. Woken, it does only its tables'
// resyncs' work, between its catch-ups, so that a resync does not wait for a
// destination's pace, which can be a day, and catches up the tables whose row
// checks an admin waits for; and it sets the next catch-up by the
// pace as it is then.
// Whenever it signs in anew, it first aborts the open transactions a killed
// sink of the destination left.
func (e *Engine) runBatch(ctx context.Context, latest func() (Destination, time.Duration), wake <-chan struct{}) {
	var db *sql.DB
	var account snowflake.Account
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()
	aborted := false
	next := time.Now()
	var caughtUp time.Time
	destination, _ := latest()
	checks := e.checksOf(destination.Name)
	for {
		checks.paced(next)
		timer := time.NewTimer(time.Until(next))
		full := true
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		case <-wake:
			full = false
		case <-checks.hurried():
			full = false
		}
		timer.Stop()
		d, interval := latest()
		if d.Streaming {
			return
		}
		e.Metrics.keep(d)
		e.Metrics.pace(d.Name, interval)
		if db == nil || !sameAccount(account, d.Account) {
			if db != nil {
				_ = db.Close()
			}
			db, account, aborted = snowflake.Open(d.Account), d.Account, false
		}
		if !aborted && !e.keepOthers {
			aborted = e.abortOthers(ctx, db, d)
		}
		started := time.Now()
		catchUp := e.CatchUp
		if !full {
			catchUp = e.Resync
		}
		if err := catchUp(ctx, db, d); err != nil && ctx.Err() == nil {
			e.logger().Warn("catching up failed", "destination", d.Name, "resyncs only", !full, "error", err.Error())
		}
		if full {
			caughtUp = started
		}
		// Woken, too, as the pace may be another than at the last catch-up.
		if !caughtUp.IsZero() {
			next = caughtUp.Add(interval)
			e.Metrics.due(d.Name, next)
		}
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
	session, err := OpenSession(ctx, db)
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

// CatchUp catches each of the destination's tables up once, with its
// resync, if it has one. A failure of the customer's account stops every
// table, with what to do; a transient one is returned, to be tried again.
func (e *Engine) CatchUp(ctx context.Context, db *sql.DB, d Destination) error {
	return e.catchUp(ctx, db, d, true)
}

// Resync does the work of the destination's tables' resyncs once: it starts
// those asked for, catches their copies up, and replaces the warehouse
// tables' rows with those done, but catches no table up, but one starting
// in place.
func (e *Engine) Resync(ctx context.Context, db *sql.DB, d Destination) error {
	return e.catchUp(ctx, db, d, false)
}

// failedAll counts a failure of a destination's catch-up before any of its
// tables', which each table's catch-up failed with, and is tried again, and
// returns it; one of the sink stopping is none.
func (e *Engine) failedAll(ctx context.Context, d Destination, err error) error {
	for _, t := range d.Tables {
		if !t.CopyOnly && ctx.Err() == nil {
			e.Metrics.failed(d.Name, t.Table.String(), snowflake.Kind(err), false)
		}
	}
	return err
}

// resyncing reports whether a table may have a resync's work to do: it has
// a request, the source copies it again for one, or only its resync runs.
func resyncing(d Destination, t DestinationTable) bool {
	return d.Requests[t.Table] != "" || len(t.Scan.Resyncs) > 0 || t.CopyOnly
}

func (e *Engine) catchUp(ctx context.Context, db *sql.DB, d Destination, full bool) error {
	session, err := OpenSession(ctx, db)
	if err != nil {
		return e.notStarted(ctx, d, d.Tables, err)
	}
	defer func() { _ = session.Close() }()
	if len(d.Tables) == 0 {
		// Listing no topics would list them all.
		return nil
	}
	client, err := kgo.NewClient(e.Kafka...)
	if err != nil {
		return e.failedAll(ctx, d, err)
	}
	defer client.Close()
	topics := make([]string, len(d.Tables))
	for i, t := range d.Tables {
		topics[i] = d.topic(t)
	}
	kafka, err := listTopics(ctx, client, topics)
	if err != nil {
		return e.failedAll(ctx, d, fmt.Errorf("list the topics: %w", err))
	}
	if full {
		if err := e.forgetUndelivered(ctx, session, d); err != nil {
			return e.notStarted(ctx, d, d.Tables, err)
		}
	}
	var transient []error
	for i, t := range d.Tables {
		hurries := e.checksOf(d.Name).hurries(t.Table)
		if !resyncing(d, t) && (!full || t.CopyOnly) && !t.Resume && !hurries {
			continue
		}
		release, err := e.acquire(ctx)
		if err != nil {
			return err
		}
		added, err := e.prepare(ctx, session, d, t.Warehouse)
		if err != nil {
			release()
			transient = append(transient, e.notStarted(ctx, d, []DestinationTable{t}, err))
			continue
		}
		tc := tableCatchUp{engine: e, session: session, admin: kadm.NewClient(client), destination: d, table: t, topic: topics[i], kafka: kafka[topics[i]], added: added}
		_, err = tc.run(ctx, full || t.Resume || hurries)
		release()
		if err != nil {
			e.forgetPrepared(d, t.Warehouse)
			e.logger().Warn("a table's resync failed for now", "destination", d.Name, "table", t.Table.String(), "error", err.Error())
		}
	}
	return errors.Join(transient...)
}

// notStarted takes why tables' catch-up could not start: one the customer
// must put right stops them, with what to do; a transient one is returned,
// to be tried again.
func (e *Engine) notStarted(ctx context.Context, d Destination, tables []DestinationTable, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	fault, reason := snowflake.Classify(err)
	for _, t := range tables {
		if t.CopyOnly {
			continue
		}
		e.Metrics.failed(d.Name, t.Table.String(), snowflake.Kind(err), fault != snowflake.Transient)
		if fault != snowflake.Transient {
			e.report(ctx, d, Progress{Table: t.Table, State: v1alpha1.TableStopped, Message: reason})
		}
	}
	if fault != snowflake.Transient {
		return nil
	}
	return err
}

// topicState is what the catch-up needs of a table's topic.
type topicState struct {
	exists bool
	id     string
	// partitions are the topic's partitions' first offsets and the ends of
	// what the source committed, by partition.
	partitions []partitionState
	// err is why the partitions' offsets could not be listed, which the
	// table's catch-up fails with, to be tried again.
	err error
}

type partitionState struct{ start, end int64 }

// partitioned reports whether the topic has more than one partition.
func (k topicState) partitioned() bool { return len(k.partitions) > 1 }

// ends returns the ends of what the source committed, by partition.
func (k topicState) ends() []int64 {
	ends := make([]int64, len(k.partitions))
	for p, partition := range k.partitions {
		ends[p] = partition.end
	}
	return ends
}

// started reports whether retention dropped the start of any partition.
func (k topicState) started() bool {
	return slices.ContainsFunc(k.partitions, func(p partitionState) bool { return p.start > 0 })
}

// listTopics returns the topics' IDs, and their partitions' first offsets
// and the ends of what the source committed. The IDs are asked for before
// and after the offsets, which name no topic's ID: those of a topic made
// again meanwhile may be the old one's or the new one's.
func listTopics(ctx context.Context, client *kgo.Client, topics []string) (map[string]topicState, error) {
	admin := kadm.NewClient(client)
	before, err := describeTopics(ctx, client, topics)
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
	details, err := describeTopics(ctx, client, topics)
	if err != nil {
		return nil, err
	}
	states := map[string]topicState{}
	for _, topic := range topics {
		detail, ok := details[topic]
		if !ok || detail.ErrorCode != 0 || len(detail.Partitions) == 0 {
			continue
		}
		state := topicState{exists: true, id: hex.EncodeToString(detail.TopicID[:]), partitions: make([]partitionState, len(detail.Partitions))}
		if before[topic].TopicID != detail.TopicID {
			state.err = fmt.Errorf("the topic %s was made again while it was listed", topic)
			states[topic] = state
			continue
		}
		for p := range state.partitions {
			start, okStart := starts.Lookup(topic, int32(p))
			end, okEnd := ends.Lookup(topic, int32(p))
			switch {
			case !okStart || !okEnd:
				state.err = fmt.Errorf("the offsets of partition %d of the topic %s were not listed", p, topic)
			case start.Err != nil:
				state.err = fmt.Errorf("list the start of partition %d of the topic %s: %w", p, topic, start.Err)
			case end.Err != nil:
				state.err = fmt.Errorf("list the end of partition %d of the topic %s: %w", p, topic, end.Err)
			}
			state.partitions[p] = partitionState{start: start.Offset, end: end.Offset}
		}
		states[topic] = state
	}
	return states, nil
}

// describeTopics returns the topics as Kafka has them now: kadm answers from
// the client's cache, up to 5 seconds old, which would give a topic made
// again its old ID.
func describeTopics(ctx context.Context, client *kgo.Client, topics []string) (map[string]kmsg.MetadataResponseTopic, error) {
	request := kmsg.NewPtrMetadataRequest()
	for _, topic := range topics {
		asked := kmsg.NewMetadataRequestTopic()
		asked.Topic = &topic
		request.Topics = append(request.Topics, asked)
	}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nil, err
	}
	details := map[string]kmsg.MetadataResponseTopic{}
	for _, detail := range response.Topics {
		if detail.ErrorCode == kerr.TopicAuthorizationFailed.Code {
			return nil, kerr.TopicAuthorizationFailed
		}
		if detail.Topic != nil {
			details[*detail.Topic] = detail
		}
	}
	return details, nil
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

	// target is the table the run merges into: the warehouse table, or a
	// resync's copy.
	target string
	// rows are the warehouse table's in the offsets table, or nil if it has
	// none, once rowsRead: the first attempt goes on from them.
	rows     *offsetsRow
	rowsRead bool
	// memory is what a streaming table's batches may hold; nil in batch.
	memory *memory
	// copy is the resync attempt's row, for a run of its copy: it writes
	// neither the table's status nor its metrics nor the consumer group's
	// offsets, and fails its attempt where a table would stop.
	copy *offsetsRow
	// inPlace says the table starts in place, Loading until the source has
	// copied it again; resyncing, that a resync's copy replaces it.
	inPlace, resyncing bool
	// caughtUp says the run caught up with the end of the topic it read to,
	// and worked that it had something to read, for which the warehouse ran.
	caughtUp, worked bool
	// stopped is where a copy waits, if it does.
	stopped *copyStop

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
// and reports how far it got. A streaming table tries once, as its schedule
// has it tried again.
func (r *tableRun) catchUp(ctx context.Context) outcome {
	backoff, tries := cmp.Or(r.engine.Backoff, time.Second), attempts
	if r.destination.Streaming {
		tries = 1
	}
	for attempt := 1; ; attempt++ {
		r.progress, r.stopped = Progress{Table: r.table.Table}, nil
		err := r.attempt(ctx)
		if err != nil {
			// The warehouse table may not be as the sink thought.
			r.columns = nil
			r.engine.forgetColumns(r.destination, r.target)
			r.engine.forgetPrepared(r.destination, r.table.Warehouse)
		}
		switch {
		case err == nil && (r.caughtUp || !r.kafka.exists):
			return outcome{next: r.kafka.ends()}
		case err == nil:
			return outcome{kind: stopped}
		case ctx.Err() != nil || errors.Is(err, errStepped):
			return outcome{kind: failed}
		}
		fault, reason := snowflake.Classify(err)
		kind := snowflake.Kind(err)
		for _, cannot := range []struct {
			err  error
			kind string
		}{{ErrUndecodable, kindChange}, {ErrKeyMoved, kindChange}, {ErrCannotEvolve, snowflake.KindSchemaChange}, {ErrSchemasUnlandable, snowflake.KindSchemaChange}} {
			if errors.Is(err, cannot.err) {
				fault, kind, reason = snowflake.TableFault, cannot.kind, sentence(strings.ReplaceAll(err.Error(), cannot.err.Error()+": ", ""))
			}
		}
		skip := r.skippable(err)
		if r.copy != nil {
			// A copy of a custom source's topic waits at a message an admin
			// may skip, or at schemas no message lands with, rather than
			// failing, as its next attempt would stop there again
			// (docs/snowflake.md, Custom sources' topics). Any other copy
			// that cannot land a change fails its attempt; the customer's
			// account failing, the table says so.
			switch {
			case fault != snowflake.Transient && (skip != nil || errors.Is(err, ErrSchemasUnlandable)):
				r.stopped = &copyStop{reason: reason, at: skip}
			case fault == snowflake.TableFault:
				r.failCopy(ctx, reason)
			}
			if fault != snowflake.Transient {
				return stoppedBy(err)
			}
		} else {
			r.engine.Metrics.failed(r.destination.Name, r.table.Table.String(), kind, fault != snowflake.Transient)
			if fault != snowflake.Transient {
				r.progress.State, r.progress.Message, r.progress.StoppedAt = v1alpha1.TableStopped, reason, skip
				r.engine.report(ctx, r.destination, r.progress)
				return stoppedBy(err)
			}
		}
		r.engine.logger().Warn("catching a table up failed", "destination", r.destination.Name, "table", r.table.Table.String(), "attempt", attempt, "error", err.Error())
		if attempt == tries {
			return outcome{kind: failed}
		}
		select {
		case <-ctx.Done():
			return outcome{kind: failed}
		case <-time.After(backoff):
		}
		backoff *= 4
	}
}

// stoppedBy is how a start ended that an error stopped, which only someone
// putting it right helps: every table's, if the account refused the sign-in.
func stoppedBy(err error) outcome {
	if kind := snowflake.Kind(err); kind == snowflake.KindAuthentication || kind == snowflake.KindAccount {
		return outcome{kind: signInRefused, err: err}
	}
	return outcome{kind: stopped}
}

// errStepped stops a catch-up at a test's step.
var errStepped = errors.New("stopped at a step")

// messageError is a message a table cannot land, which an admin may skip,
// at its place in the topic.
type messageError struct {
	at  Place
	err error
}

func (e *messageError) Error() string { return e.err.Error() }
func (e *messageError) Unwrap() error { return e.err }

// skippable returns the place of the message a catch-up stopped at, if it
// stopped at one an admin may skip: one that is no change the table can
// land, but not one of a key that moved partitions, whose later changes
// would stop it again.
func skippable(err error) (Place, bool) {
	var message *messageError
	if errors.As(err, &message) {
		return message.at, true
	}
	var change *ChangeError
	if errors.As(err, &change) && !errors.Is(err, ErrKeyMoved) {
		return change.At, true
	}
	return Place{}, false
}

// skippable returns the message the run stopped at, if an admin may skip
// it: only a custom source's topics skip messages.
func (r *tableRun) skippable(err error) *v1alpha1.MessagePlace {
	at, ok := skippable(err)
	if !ok || !r.destination.Custom {
		return nil
	}
	return &v1alpha1.MessagePlace{Topic: r.topic, TopicID: r.kafka.id, Partition: at.Partition, Offset: at.Offset}
}

// copyStop is where a resync's copy of a custom source's topic waits, and
// why: at a message an admin may skip, or at schemas that no message of the
// topic lands with, until a later version of its value schema can.
type copyStop struct {
	reason string
	at     *v1alpha1.MessagePlace
}

// attempt catches the table up once, from its position in Snowflake.
func (r *tableRun) attempt(ctx context.Context) error {
	if !r.kafka.exists {
		r.progress.State, r.progress.Message = v1alpha1.TablePending, fmt.Sprintf("Waiting for the source's topic %s.", r.topic)
		r.report(ctx, r.progress)
		return nil
	}
	if r.kafka.err != nil {
		return r.kafka.err
	}
	position, found, err := r.lastPosition(ctx)
	if err != nil {
		return err
	}
	r.position, r.merged = position, found
	if r.copy != nil {
		if !found {
			// The attempt is over: another sink replaced the table, or a
			// later request started another.
			return nil
		}
		r.merged = r.copy.Merged
	}
	if stopped, copyFailed := r.positionProblem(found); stopped != "" {
		if r.copy != nil {
			r.failCopy(ctx, copyFailed)
			return nil
		}
		r.progress.State, r.progress.Message = v1alpha1.TableStopped, stopped
		if r.resyncing {
			r.progress.State, r.progress.Message = v1alpha1.TablePending, "A resync copies the table anew. "+strings.TrimSuffix(stopped, ": resync the table.")+"."
		}
		r.engine.report(ctx, r.destination, r.progress)
		return nil
	}
	if !found {
		r.position = startPosition(r.topic, r.kafka.id, len(r.kafka.partitions))
		for p, from := range startOffsets(r.destination, r.table, r.kafka) {
			r.position.Partitions[p].Next = from
		}
	} else {
		// Said while the table catches up, as each merge reports.
		r.progress.Message = addedNote(r.added)
	}
	if behind(r.position.nexts(), r.kafka.ends()) >= 0 {
		r.worked = true
		if err := r.read(ctx); err != nil {
			return err
		}
	}
	r.caughtUp = true
	r.engine.copyPosition(ctx, r.admin, r.destination, r.topic, r.kafka.ends(), r.copy != nil)
	r.progress.State, r.progress.caughtUp = r.state(), true
	if !r.merged {
		r.progress.Message = "Waiting for the table's first change."
	} else {
		r.progress.Message = addedNote(r.added)
	}
	r.report(ctx, r.progress)
	return nil
}

// lastPosition returns where the target's merges have got to, or false if
// none has merged yet.
func (r *tableRun) lastPosition(ctx context.Context) (Position, bool, error) {
	if !r.rowsRead {
		return r.session.Position(ctx, r.target)
	}
	// Another attempt may find it further on.
	r.rowsRead = false
	if r.rows == nil {
		return Position{}, false, nil
	}
	return r.rows.Position, true, nil
}

// failCopy fails a copy's attempt, with why.
func (r *tableRun) failCopy(ctx context.Context, reason string) {
	r.engine.logger().Info("a resync failed", "destination", r.destination.Name, "table", r.table.Table.String(), "attempt", r.copy.attempt(), "reason", reason)
	if err := r.session.failResync(ctx, r.copy.Table, reason); err != nil {
		r.engine.logger().Warn("could not record that a resync failed", "destination", r.destination.Name, "table", r.table.Table.String(), "error", err.Error())
	}
}

// report reports a table's progress; a copy's is the resync's, which its
// rows say.
func (r *tableRun) report(ctx context.Context, progress Progress) {
	if r.copy == nil {
		r.engine.report(ctx, r.destination, progress)
	}
}

// positionProblem says why the table cannot catch up from its position, if
// it cannot, and why a resync's copy then fails: its changes are no longer
// all in its topic, or no longer in the partitions they were.
func (r *tableRun) positionProblem(found bool) (stopped, copyFailed string) {
	missed := func(stopped string) (string, string) {
		return stopped, strings.ReplaceAll(stopped, ": resync the table.", ", so the copy misses changes: resync the table again.")
	}
	if !found {
		// A custom source's topic lands what it still holds.
		if r.kafka.started() && !r.destination.Custom {
			return missed(fmt.Sprintf("The source's topic %s no longer holds the table's first changes, which its retention dropped: resync the table.", r.topic))
		}
		return "", ""
	}
	if r.position.TopicID != r.kafka.id {
		return missed(fmt.Sprintf("The source's topic %s was made again, as when the table was removed from the source and added back, so it no longer holds the changes the warehouse table has merged: resync the table.", r.topic))
	}
	if had, has := len(r.position.Partitions), len(r.kafka.partitions); had != has {
		stopped = fmt.Sprintf("The source's topic %s has %d partitions, and had %d when the table started, so a key's changes may be in more than one: resync the table.", r.topic, has, had)
		return stopped, strings.ReplaceAll(stopped, ": resync the table.", ": resync the table again.")
	}
	// A custom source's topic's position starts where it joined its source
	// at the earliest and only moves on, so one behind where it joined
	// means it joined again after messages, not the source's, were written
	// while it was out (docs/snowflake.md, Custom sources' topics).
	for p, joined := range r.table.JoinedAt {
		if !r.destination.Custom || p >= len(r.position.Partitions) {
			break
		}
		if next := r.position.Partitions[p].Next; next < joined {
			where := "The topic " + r.topic
			if r.kafka.partitioned() {
				where = fmt.Sprintf("Partition %d of the topic %s", p, r.topic)
			}
			return fmt.Sprintf("%s holds messages from offset %d to %d, written while the topic was out of its source, which are not the source's: resync the table.", where, next, joined),
				fmt.Sprintf("The topic %s joined its source again while the resync ran: resync the table again.", r.topic)
		}
	}
	for p, partition := range r.kafka.partitions {
		if next := r.position.Partitions[p].Next; next < partition.start {
			where := "the source's topic " + r.topic
			if r.kafka.partitioned() {
				where = fmt.Sprintf("partition %d of the source's topic %s", p, r.topic)
			}
			return missed(fmt.Sprintf("The table fell behind %s, whose retention dropped its changes from offset %d to %d: resync the table.", where, next, partition.start))
		}
	}
	return "", ""
}

// startOffsets is where in each partition a table's first load starts: a
// custom source's topic's at the later of its start and where it joined
// the source, where its resyncs start too, and a Postgres table's at its
// start, the source's first copy of its rows.
func startOffsets(d Destination, t DestinationTable, kafka topicState) []int64 {
	from := make([]int64, len(kafka.partitions))
	for p, partition := range kafka.partitions {
		from[p] = partition.start
		if d.Custom && p < len(t.JoinedAt) {
			from[p] = max(from[p], t.JoinedAt[p])
		}
	}
	return from
}

// behind returns the first partition whose next offset is before its end,
// or -1 if none is.
func behind(next, ends []int64) int {
	for p := range next {
		if next[p] < ends[p] {
			return p
		}
	}
	return -1
}

// state is the table's state once its changes merged, or Pending before
// the first.
func (r *tableRun) state() string {
	switch {
	case !r.merged:
		return v1alpha1.TablePending
	case r.table.Snapshotting || r.inPlace:
		return v1alpha1.TableLoading
	}
	return v1alpha1.TableMerging
}

// read reads the table's topic from its position to the end the source
// had committed, every partition, with the transactions' markers, which
// take offsets too, and merges its changes batch by batch. A batch may hold
// changes of several partitions; each key's are all in one, in order.
func (r *tableRun) read(ctx context.Context) error {
	ends := r.kafka.ends()
	next := r.position.nexts()
	consume := map[int32]kgo.Offset{}
	for p := range next {
		if next[p] < ends[p] {
			consume[int32(p)] = kgo.NewOffset().At(next[p])
		}
	}
	// An offset retention dropped meanwhile fails the read, which the next
	// attempt finds behind its partition's start, rather than going on from
	// the partition's start.
	opts := append(append([]kgo.Opt{}, r.engine.Kafka...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{r.topic: consume}), kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.KeepControlRecords())
	if r.memory != nil {
		opts = append(opts, kgo.FetchMaxBytes(streamingBatch))
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer client.Close()
	// A partition read to its end is fetched no more, so that the others'
	// records cannot hide one that gives none, which the poll's timeout
	// then finds.
	pauseAtEnd := func(p int32) {
		if next[p] >= ends[p] {
			client.PauseFetchPartitions(map[string][]int32{r.topic: {p}})
		}
	}
	if r.destination.Custom {
		r.engine.Decoder.ForgetSubjects(r.topic)
	}
	maxChanges, maxBytes := cmp.Or(r.engine.BatchChanges, DefaultBatchChanges), cmp.Or(r.engine.BatchBytes, DefaultBatchBytes)
	maxBytes = r.memory.batchBytes(maxBytes)
	pollTimeout := cmp.Or(r.engine.PollTimeout, 30*time.Second)
	var batch []Change
	size := 0
	for p := behind(next, ends); p >= 0; p = behind(next, ends) {
		pollCtx, cancel := context.WithTimeout(ctx, pollTimeout)
		fetches := client.PollFetches(pollCtx)
		stalled := pollCtx.Err() != nil
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if stalled {
			return fmt.Errorf("the topic %s gave no records of partition %d after offset %d within %s, though it has them to %d", r.topic, p, next[p], pollTimeout, ends[p])
		}
		if err := fetches.Err(); err != nil {
			return fmt.Errorf("read the topic %s: %w", r.topic, err)
		}
		for _, record := range fetches.Records() {
			p := record.Partition
			if int(p) >= len(next) || record.Offset < next[p] || record.Offset >= ends[p] {
				continue
			}
			// Until the record is handled, a flush puts the partition at it.
			next[p] = record.Offset
			if record.Attrs.IsControl() {
				next[p]++
				pauseAtEnd(p)
				continue
			}
			at := Place{Partition: p, Offset: record.Offset, Partitioned: r.kafka.partitioned()}
			if r.table.skips(r.kafka.id, p, record.Offset) {
				next[p]++
				pauseAtEnd(p)
				continue
			}
			change, ok, err := r.decode(ctx, at, record)
			if err != nil {
				// The changes before it land, and the table resumes from
				// it; if they do not, they are tried again first.
				if flushErr := r.flush(ctx, batch, next); flushErr != nil {
					return flushErr
				}
				if errors.Is(err, ErrUndecodable) {
					err = &messageError{at: at, err: err}
				}
				return err
			}
			if !ok {
				next[p]++
				pauseAtEnd(p)
				continue
			}
			change.Size = len(record.Key) + len(record.Value)
			if change.Op == OpTruncate {
				if err := r.flush(ctx, batch, next); err != nil {
					return err
				}
				batch, size = nil, 0
				if r.kafka.partitioned() {
					return fmt.Errorf("%w: the change at %s truncates the table, which a topic of several partitions cannot order against the changes in its other partitions: resync the table", ErrUndecodable, at)
				}
				if err := r.truncate(ctx, change); err != nil {
					return err
				}
				next[p]++
				pauseAtEnd(p)
				continue
			}
			if len(batch) > 0 && (len(batch) >= maxChanges || size >= maxBytes || !batch[0].Table.SameColumns(change.Table)) {
				if err := r.flush(ctx, batch, next); err != nil {
					return err
				}
				full := size >= maxBytes
				batch, size = nil, 0
				if err := r.memory.next(ctx, full); err != nil {
					return err
				}
				maxBytes = r.memory.batchBytes(cmp.Or(r.engine.BatchBytes, DefaultBatchBytes))
			}
			batch, size = append(batch, change), size+len(record.Value)
			next[p]++
			pauseAtEnd(p)
		}
	}
	if len(batch) == 0 && r.merged && behind(r.position.nexts(), ends) >= 0 {
		// Only the transactions' markers, or aborted ones' changes, since
		// the position: it moves past them, so that the topic's retention
		// does not seem to have dropped changes once it drops them.
		position := r.position.movedTo(ends)
		if err := r.session.Record(ctx, r.target, position, r.copy != nil); err != nil {
			return err
		}
		r.position = position
		return nil
	}
	return r.flush(ctx, batch, ends)
}

// decode decodes a record of the table's topic with the decoder of the
// destination's source's kind.
func (r *tableRun) decode(ctx context.Context, at Place, record *kgo.Record) (Change, bool, error) {
	if r.destination.Custom {
		return r.engine.Decoder.DecodeRecord(ctx, r.topic, at, record.Key, record.Value, record.Timestamp)
	}
	return r.engine.Decoder.Decode(ctx, at, record.Key, record.Value, record.Headers)
}

// flush merges a batch, recording each partition's position as to's, the
// offset of its first record after the batch. A batch without changes, of
// only the transactions' markers, is not worth a transaction.
func (r *tableRun) flush(ctx context.Context, batch []Change, to []int64) error {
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
		before := slices.IndexFunc(batch, func(c Change) bool { return c.place() == changeErr.At })
		if before < 0 {
			return err
		}
		if flushErr := r.flush(ctx, batch[:before], positionsBefore(batch, before, to)); flushErr != nil {
			return flushErr
		}
		if errors.Is(err, ErrKeyMoved) {
			return r.keyMoved(changeErr.At)
		}
		return fmt.Errorf("%w: %w", ErrUndecodable, err)
	}
	if err != nil {
		return err
	}
	started := time.Now()
	if err := r.session.Load(ctx, table, rows); err != nil {
		return err
	}
	if err := r.engine.stepped("loaded"); err != nil {
		return err
	}
	position := r.position.movedTo(to)
	merged, moved, err := r.session.Merge(ctx, r.target, table, position, r.copy != nil)
	if err != nil {
		return err
	}
	if moved {
		return r.landBeforeMoved(ctx, table, batch, to)
	}
	r.position, r.merged = position, true
	if r.copy != nil {
		r.copy.Merged = true
	} else {
		r.engine.Metrics.batch(r.destination.Name, r.table.Table.String(), batchSize(batch), time.Since(started))
	}
	if err := r.engine.stepped("merged"); err != nil {
		return err
	}
	r.engine.copyPosition(ctx, r.admin, r.destination, r.topic, position.nexts(), r.copy != nil)
	if err := r.engine.stepped("copied"); err != nil {
		return err
	}
	r.recordMerge(ctx, merged, batch[len(batch)-1].CommittedAt)
	return r.engine.stepped("reported")
}

// landBeforeMoved lands the changes of a batch, still loaded, before the
// first change of a key the warehouse table holds from another partition,
// then stops the table.
func (r *tableRun) landBeforeMoved(ctx context.Context, table *Table, batch []Change, to []int64) error {
	moved, err := r.session.MovedRows(ctx, r.target, table)
	if err != nil {
		return err
	}
	keys := map[string]bool{}
	for _, row := range moved {
		i := slices.IndexFunc(batch, func(c Change) bool { return c.Partition == row.Partition && c.Offset == row.Offset })
		if i < 0 {
			return fmt.Errorf("the batch has no change at partition %d, offset %d, which the warehouse table holds from another partition", row.Partition, row.Offset)
		}
		key, err := keyOf(batch[i])
		if err != nil {
			return err
		}
		keys[key] = true
	}
	first := slices.IndexFunc(batch, func(c Change) bool {
		key, err := keyOf(c)
		return err == nil && keys[key]
	})
	if first < 0 {
		// The table changed meanwhile, as when a resync replaced it: the
		// batch is tried again.
		return errors.New("the keys that moved partitions are no longer in the batch")
	}
	if err := r.flush(ctx, batch[:first], positionsBefore(batch, first, to)); err != nil {
		return err
	}
	return r.keyMoved(batch[first].place())
}

// keyMoved is the error of a key whose changes are in more than one of the
// topic's partitions, the change at at in another than its earlier ones.
func (r *tableRun) keyMoved(at Place) error {
	return fmt.Errorf("%w of the source's topic %s, at %s: its writers must hash keys alike, as Java's clients and franz-go do with murmur2, and librdkafka's with the partitioner murmur2_random. Once they do, resync the table", ErrKeyMoved, r.topic, at)
}

// positionsBefore returns each partition's offset to go on from after the
// changes of a batch before index i land: that of its first change from i
// on, or to's if it has none.
func positionsBefore(batch []Change, i int, to []int64) []int64 {
	next := slices.Clone(to)
	seen := map[int32]bool{}
	for _, change := range batch[i:] {
		if !seen[change.Partition] {
			seen[change.Partition] = true
			next[change.Partition] = change.Offset
		}
	}
	return next
}

func batchSize(batch []Change) int64 {
	var size int64
	for _, change := range batch {
		size += int64(change.Size)
	}
	return size
}

// takeColumns makes sure the warehouse table takes a batch's columns: it
// creates the table on its first change, and changes it as its source
// table's columns change (docs/snowflake.md, Changing tables). Columns it
// made sure of once it takes again without asking Snowflake, until a
// catch-up of the table fails.
func (r *tableRun) takeColumns(ctx context.Context, table *Table) error {
	if verified := r.engine.verifiedColumns(r.destination, r.target); verified != nil && verified.SameColumns(table) {
		r.columns = table
		return nil
	}
	exists, err := r.session.exists(ctx, r.target)
	if err != nil {
		return err
	}
	if !exists {
		if r.copy != nil && r.merged {
			// Made again, it would miss the rows merged into it.
			return fmt.Errorf("%w: the resync's copy %s is gone, though rows merged into it: resync the table again", ErrUndecodable, r.target)
		}
		if !r.merged {
			r.report(ctx, Progress{Table: r.table.Table, State: v1alpha1.TableCreating})
		}
		if err := r.session.CreateTable(ctx, r.target, table, r.copy != nil); err != nil {
			return err
		}
	}
	// A table just created is checked too, which proves the type mapping
	// reads back as it wrote.
	warehouse, err := r.session.Evolve(ctx, r.target, table, r.kafka.partitioned())
	if err != nil {
		return err
	}
	if added := slices.DeleteFunc(slices.Clone(warehouse.added), func(c string) bool { return slices.Contains(r.added, c) }); len(added) > 0 {
		r.engine.logger().Info("added columns to a warehouse table", "destination", r.destination.Name, "table", r.target, "columns", added)
	}
	r.added, r.columns = warehouse.added, table
	r.progress.Message = addedNote(r.added)
	r.engine.verify(r.destination, r.target, table)
	if r.copy == nil {
		r.engine.remember(r.destination, r.target, r.added)
	}
	return nil
}

// truncate marks every row of the warehouse table deleted that a truncate
// deleted, with the position after it.
func (r *tableRun) truncate(ctx context.Context, change Change) error {
	position := r.position.clone()
	position.Partitions[0].Next = max(change.Offset+1, position.Partitions[0].Next)
	// The warehouse table may not exist yet: none of the table's changes
	// merged, only truncates. Then it holds none of the table's rows.
	exists := r.columns != nil
	if !exists && r.merged {
		var err error
		if exists, err = r.session.exists(ctx, r.target); err != nil {
			return err
		}
	}
	var marked int64
	var err error
	if exists {
		marked, err = r.session.Truncate(ctx, r.target, change.Offset, change.CommittedAt, position, r.copy != nil)
	}
	position.Partitions[0].TruncatedAt = max(position.Partitions[0].TruncatedAt, change.Offset)
	if !exists {
		err = r.session.Record(ctx, r.target, position, r.copy != nil)
	}
	if err != nil {
		return err
	}
	r.position = position
	if exists && r.copy != nil {
		r.copy.Merged = true
	}
	r.merged = r.merged || r.copy == nil || exists
	r.engine.copyPosition(ctx, r.admin, r.destination, r.topic, position.nexts(), r.copy != nil)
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
	r.report(ctx, r.progress)
	r.progress.Merged, r.progress.LatestChangeAt = 0, time.Time{}
}

// copyPosition commits a table's position in each partition to the
// destination's consumer group, as a copy for the lag and the alerts; a
// failure only delays it until the next catch-up. A resync's copy's position is no table's.
func (e *Engine) copyPosition(ctx context.Context, admin *kadm.Client, d Destination, topic string, next []int64, copy bool) {
	if copy {
		return
	}
	var offsets kadm.Offsets
	for p, at := range next {
		offsets.Add(kadm.Offset{Topic: topic, Partition: int32(p), At: at, LeaderEpoch: -1})
	}
	err := commitPosition(ctx, func(ctx context.Context) error {
		responses, err := admin.CommitOffsets(ctx, Group(d.Name), offsets)
		if err != nil {
			return err
		}
		return responses.Error()
	}, time.Second)
	if err != nil {
		e.logger().Info("could not copy a table's position to its consumer group", "destination", d.Name, "topic", topic, "error", err.Error())
	}
}

// commitPosition tries a commit up to three times, wait apart: until the
// next one, up to a day later, the console would show what the table has
// caught up with as waiting.
func commitPosition(ctx context.Context, commit func(context.Context) error, wait time.Duration) error {
	const tries = 3
	for try := 1; ; try++ {
		err := commit(ctx)
		if err == nil || try == tries {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait):
		}
	}
}

func (e *Engine) report(ctx context.Context, d Destination, progress Progress) {
	if !progress.resyncOnly {
		e.Metrics.observe(d.Name, progress)
	}
	reporter := e.reporter(d)
	if reporter == nil {
		return
	}
	if err := reporter.Report(ctx, d.Name, progress); err != nil {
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

// checkRows checks the rows of a Postgres source's destination's tables
// beside the engine until ctx ends, which the function it returns waits for.
func (e *Engine) checkRows(ctx context.Context, latest func() (Destination, time.Duration)) (wait func()) {
	d, _ := latest()
	if e.Checker == nil || d.Custom {
		return func() {}
	}
	e.checksMu.Lock()
	defer e.checksMu.Unlock()
	if e.checker == nil {
		e.checker = &checker{
			kafka: e.Kafka, decoder: e.Decoder, postgres: newDatabases(*e.Checker, e.Kafka), hold: e.holdTable, logger: e.logger(), pollTimeout: e.PollTimeout,
		}
	}
	checks := newRowChecks(e.checker, latest, e.Reporter, e.logger())
	if e.rowChecks == nil {
		e.rowChecks = map[string]*rowChecks{}
	}
	e.rowChecks[d.Name] = checks
	done := make(chan struct{})
	go func() {
		defer close(done)
		checks.run(ctx)
	}()
	return func() {
		<-done
		e.checksMu.Lock()
		defer e.checksMu.Unlock()
		delete(e.rowChecks, d.Name)
	}
}

// checksOf are a destination's running row checks, or nil.
func (e *Engine) checksOf(destination string) *rowChecks {
	e.checksMu.Lock()
	defer e.checksMu.Unlock()
	return e.rowChecks[destination]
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
