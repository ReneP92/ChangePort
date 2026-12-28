package sink

import (
	"cmp"
	"context"
	"database/sql/driver"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/semaphore"

	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// runStreaming catches a destination's tables up as their changes arrive,
// until ctx ends, the destination no longer streams or it signs in as
// another, and returns once every table's start has ended.
func (e *Engine) runStreaming(ctx context.Context, latest func() (Destination, time.Duration), wake <-chan struct{}) {
	first, _ := latest()
	client, err := kgo.NewClient(e.Kafka...)
	if err != nil {
		_ = e.failedAll(ctx, first, err)
		e.logger().Warn("streaming failed", "destination", first.Name, "error", err.Error())
		select {
		case <-ctx.Done():
		case <-time.After(retryAtMost):
		}
		return
	}
	defer client.Close()
	db := snowflake.Open(first.Account)
	// Each running table keeps its session until its next start.
	db.SetMaxIdleConns(streamingAtOnce)
	defer func() { _ = db.Close() }()
	defer e.pace(ctx, first)()
	e.Metrics.streaming(first.Name)

	starter := &starter{engine: e, open: func(ctx context.Context) (*Session, error) { return OpenSession(ctx, db) }, client: client, admin: kadm.NewClient(client)}
	stream := stream{
		every: lookEvery,
		wake:  wake,
		latest: func() (Destination, bool) {
			d, _ := latest()
			e.Metrics.keep(d)
			return d, d.Streaming && sameAccount(first.Account, d.Account)
		},
		ends: func(ctx context.Context, d Destination) (map[cdc.Table][]int64, error) {
			return tableEnds(ctx, starter.admin, d)
		},
		start:    starter.start,
		upToDate: func(d Destination, tables []cdc.Table) { e.Metrics.upToDate(d.Name, tables) },
		refused: func(ctx context.Context, d Destination, err error) {
			_ = e.notStarted(ctx, d, d.Tables, err)
		},
		logger: e.logger(),
	}
	stream.run(ctx)
}

// pace has a streaming destination's progress reported at a pace of its
// own, until the function it returns is called.
func (e *Engine) pace(ctx context.Context, d Destination) func() {
	if e.Reporter == nil {
		return func() {}
	}
	paced := newPacedReporter(e.Reporter)
	e.pacedMu.Lock()
	defer e.pacedMu.Unlock()
	if e.paced == nil {
		e.paced = map[string]*pacedReporter{}
	}
	e.paced[d.Name] = paced
	return func() {
		paced.close(ctx, d.Name)
		e.pacedMu.Lock()
		defer e.pacedMu.Unlock()
		delete(e.paced, d.Name)
	}
}

// reporter is where a destination's progress goes, or nil.
func (e *Engine) reporter(d Destination) Reporter {
	e.pacedMu.Lock()
	defer e.pacedMu.Unlock()
	if paced, ok := e.paced[d.Name]; ok {
		return paced
	}
	return e.Reporter
}

// tableEnds returns where the topics of the destination's tables end, of
// what the source committed. It leaves out a topic that does not exist or
// that Kafka gives no end of now, and a refused table's without a resync,
// which nothing reads.
func tableEnds(ctx context.Context, admin *kadm.Client, d Destination) (map[cdc.Table][]int64, error) {
	topics := map[cdc.Table]string{}
	var names []string
	for _, t := range d.Tables {
		if t.CopyOnly && d.Requests[t.Table] == "" && len(t.Scan.Resyncs) == 0 {
			continue
		}
		topics[t.Table] = d.topic(t)
		names = append(names, topics[t.Table])
	}
	byTopic, err := listEnds(ctx, admin, names)
	if err != nil {
		return nil, err
	}
	ends := map[cdc.Table][]int64{}
	for table, topic := range topics {
		if topicEnds, ok := byTopic[topic]; ok {
			ends[table] = topicEnds
		}
	}
	return ends, nil
}

// listEnds returns where the topics' partitions end, of what the source
// committed, without the topics that do not give all of theirs.
func listEnds(ctx context.Context, admin *kadm.Client, topics []string) (map[string][]int64, error) {
	if len(topics) == 0 {
		// Listing no topics would list them all.
		return nil, nil
	}
	listed, err := admin.ListCommittedOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	ends := map[string][]int64{}
	for topic, partitions := range listed {
		topicEnds := make([]int64, len(partitions))
		complete := len(partitions) > 0
		for p := range topicEnds {
			at, ok := partitions[int32(p)]
			complete = complete && ok && at.Err == nil
			topicEnds[p] = at.Offset
		}
		if complete {
			ends[topic] = topicEnds
		}
	}
	return ends, nil
}

// starter starts a streaming destination's tables.
type starter struct {
	engine *Engine
	open   func(context.Context) (*Session, error)
	client *kgo.Client
	admin  *kadm.Client

	// mu guards what the first start does for all: aborted says the open
	// transactions a killed sink left are aborted. No start gets further
	// before, so that none of them is another start's.
	mu      sync.Mutex
	aborted bool
}

// start catches a table up once, with its resync, if it has one.
func (s *starter) start(ctx context.Context, d Destination, t DestinationTable) outcome {
	e := s.engine
	memory, err := e.takeMemory(ctx)
	if err != nil {
		return outcome{kind: failed}
	}
	defer memory.release()
	session, err := s.open(ctx)
	if err != nil {
		return s.notStarted(ctx, d, t, err)
	}
	ended := s.run(ctx, session, d, t, memory)
	if ended.kind == caughtUp {
		_ = session.Close()
	} else {
		session.discard()
	}
	return ended
}

func (s *starter) run(ctx context.Context, session *Session, d Destination, t DestinationTable, memory *memory) outcome {
	e, topic := s.engine, d.topic(t)
	if err := s.ready(ctx, session, d); err != nil {
		return s.notStarted(ctx, d, t, err)
	}
	kafka, err := listTopics(ctx, s.client, []string{topic})
	if err != nil {
		return s.notStarted(ctx, d, t, fmt.Errorf("list the topic: %w", err))
	}
	added, err := e.prepare(ctx, session, d, t.Warehouse)
	if err != nil {
		return s.notStarted(ctx, d, t, err)
	}
	c := tableCatchUp{engine: e, session: session, admin: s.admin, destination: d, table: t, topic: topic, kafka: kafka[topic], added: added, memory: memory}
	ended, err := c.run(ctx, true)
	if err != nil {
		e.forgetPrepared(d, t.Warehouse)
		e.logger().Warn("a table's resync failed for now", "destination", d.Name, "table", t.Table.String(), "error", err.Error())
	}
	return ended
}

// ready does what a destination's first start does for all of them.
func (s *starter) ready(ctx context.Context, session *Session, d Destination) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.aborted && !s.engine.keepOthers {
		if err := session.AbortOthers(ctx); err != nil {
			return fmt.Errorf("abort the transactions of killed sinks: %w", err)
		}
		s.aborted = true
	}
	return s.engine.forgetUndelivered(ctx, session, d)
}

// notStarted is how a start ended that an error kept from catching up. A
// refused sign-in is said of every table, by the stream.
func (s *starter) notStarted(ctx context.Context, d Destination, t DestinationTable, err error) outcome {
	if refused := stoppedBy(err); refused.kind == signInRefused {
		return refused
	}
	if s.engine.notStarted(ctx, d, []DestinationTable{t}, err) == nil {
		return outcome{kind: stopped}
	}
	if ctx.Err() == nil {
		s.engine.logger().Warn("a table's catch-up did not start", "destination", d.Name, "table", t.Table.String(), "error", err.Error())
	}
	return outcome{kind: failed}
}

// discard ends the session and its connection, which the pool would
// otherwise hand to the next start: one that failed may hold a transaction,
// or be one Snowflake has ended.
func (s *Session) discard() {
	_ = s.conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = s.conn.Close()
}

const (
	// DefaultStreamingBytes is how much the tables of all streaming
	// destinations hold at once by default.
	DefaultStreamingBytes = 128 << 20
	// streamingBatch is the most bytes of messages a streaming table's
	// batch holds, and how much of them it fetches at once; once one was
	// full, as while a table is far behind, DefaultBatchBytes if that much
	// is free.
	streamingBatch = 8 << 20
)

// memory is one start's part of the engine's StreamingBytes.
type memory struct {
	of   *semaphore.Weighted
	held int64
}

// takeMemory waits for a start's part, holding nothing meanwhile.
func (e *Engine) takeMemory(ctx context.Context) (*memory, error) {
	e.streamingMemoryOnce.Do(func() {
		e.streamingMemory = semaphore.NewWeighted(cmp.Or(e.StreamingBytes, DefaultStreamingBytes))
	})
	if err := e.streamingMemory.Acquire(ctx, streamingBatch); err != nil {
		return nil, err
	}
	return &memory{of: e.streamingMemory, held: streamingBatch}, nil
}

// next has a start go on after a batch it is done with. It waits behind the
// starts that wait for their memory, so that tables far behind, whose starts
// take hours, hold up the others for a batch at most. After a batch that
// filled its part, the next may be a large one.
func (m *memory) next(ctx context.Context, full bool) error {
	if m == nil {
		return nil
	}
	m.release()
	m.held = 0
	if err := m.of.Acquire(ctx, streamingBatch); err != nil {
		return err
	}
	m.held = streamingBatch
	if full {
		m.grow()
	}
	return nil
}

// grow takes enough for a batch of DefaultBatchBytes, if it is free now:
// waiting for it, two tables could wait for each other.
func (m *memory) grow() {
	if m.held < DefaultBatchBytes && m.of.TryAcquire(DefaultBatchBytes-m.held) {
		m.held = DefaultBatchBytes
	}
}

// batchBytes is how many bytes a batch may hold, of most at most.
func (m *memory) batchBytes(most int) int {
	if m == nil {
		return most
	}
	return min(most, int(m.held))
}

func (m *memory) release() { m.of.Release(m.held) }
