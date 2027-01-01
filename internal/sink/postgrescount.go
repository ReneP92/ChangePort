package sink

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/rowcount"
)

// SourceDatabase is how the sink reaches a Postgres source's database, as
// the source's role.
type SourceDatabase struct {
	// Problem is why it cannot, if it cannot, in words for the customer.
	Problem    string
	Connection cdc.Connection
	Names      cdc.Names
	// Retention is how long the source's topics keep messages.
	Retention time.Duration
	// Paused says the source is, whose slot then confirms nothing.
	Paused bool
}

const (
	// readEarlier is how long before a count the changes that it may have
	// missed are read from: a change can be in the topic shortly before its
	// transaction can be seen, as while its commit waits for a standby.
	readEarlier = 10 * time.Minute
	// maxCounting is how long counting a table may take at most.
	maxCounting = 6 * time.Hour
	// maxPassing is how long a count waits for the source to pass on the
	// changes it saw.
	maxPassing = 10 * time.Minute
)

// databases counts tables in the sources' databases.
type databases struct {
	checker cdc.Checker
	kafka   []kgo.Opt
	// passing and sleep are maxPassing and a plain sleep by default.
	passing time.Duration
	sleep   func(context.Context, time.Duration) error

	// comparing has a token while one check has Postgres compare keys,
	// whose connection is the only one besides a count's.
	comparing chan struct{}
}

func newDatabases(checker cdc.Checker, kafka []kgo.Opt) *databases {
	return &databases{checker: checker, kafka: kafka, comparing: make(chan struct{}, 1)}
}

func (p *databases) resting() func(context.Context, time.Duration) error {
	if p.sleep != nil {
		return p.sleep
	}
	return sleep
}

func (p *databases) connect(ctx context.Context, d Destination) (*pgx.Conn, error) {
	if d.Postgres == nil {
		return nil, errors.New("the destination has no Postgres source")
	}
	if d.Postgres.Problem != "" {
		return nil, noResult{Reason: d.Postgres.Problem}
	}
	conn, err := p.checker.Connect(ctx, d.Postgres.Connection)
	if err != nil && ctx.Err() == nil {
		return nil, noResult{Reason: err.Error()}
	}
	return conn, err
}

// count counts a table, in the pieces of rowcount.Source, and waits until
// the source passed on every change that the count saw.
func (p *databases) count(ctx context.Context, d Destination, t DestinationTable, ranges []keyRange, progress func(rows, estimated int64)) (*postgresCount, error) {
	conn, err := p.connect(ctx, d)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	problem, err := p.checker.CheckRows(ctx, conn, d.Postgres.Names, t.Table)
	if err != nil {
		return nil, err
	}
	if problem != "" {
		return nil, noResult{Reason: problem}
	}
	client, err := kgo.NewClient(p.kafka...)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	topic := d.topic(t)
	counted := &postgresCount{}
	if counted.topicID, counted.from, err = offsetsSince(ctx, client, topic, time.Now().Add(-readEarlier)); err != nil {
		return nil, err
	}

	limit := maxCounting
	why := "Counting the table in Postgres took longer than " + inWords(limit) + "."
	if half := d.Postgres.Retention / 2; half > 0 && half < limit {
		limit, why = half, "Counting the table in Postgres took longer than "+inWords(half)+", half of the time the source's topics keep messages."
	}
	counting, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	if err := p.countPieces(counting, conn, t.Table, counted, ranges, progress); err != nil {
		if counting.Err() != nil && ctx.Err() == nil {
			return nil, noResult{Reason: why}
		}
		return nil, err
	}
	if err := p.passedOn(ctx, conn, d.Postgres.Names.Slot); err != nil {
		return nil, err
	}
	kafka, err := listTopics(ctx, client, []string{topic})
	if err != nil {
		return nil, err
	}
	state := kafka[topic]
	if state.err != nil {
		return nil, state.err
	}
	if state.id != counted.topicID || len(state.partitions) != len(counted.from) {
		return nil, tableChanged
	}
	counted.until = state.ends()
	return counted, nil
}

// describe returns a table's key and partitions.
func (p *databases) describe(ctx context.Context, d Destination, t DestinationTable) (rowcount.TableShape, error) {
	conn, err := p.connect(ctx, d)
	if err != nil {
		return rowcount.TableShape{}, err
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	shape, err := rowcount.Source{Conn: conn}.Describe(ctx, t.Table)
	if err != nil {
		return rowcount.TableShape{}, noCount(err)
	}
	return shape, nil
}

func (p *databases) countPieces(ctx context.Context, conn *pgx.Conn, table cdc.Table, counted *postgresCount, ranges []keyRange, progress func(rows, estimated int64)) error {
	source := rowcount.Source{Conn: conn, Sleep: p.resting()}
	shape, err := source.Describe(ctx, table)
	if err != nil {
		return noCount(err)
	}
	_, ordered := rowcount.OrderOf(shape.Key)
	if len(ranges) > 0 && !ordered {
		return tableChanged
	}
	only := make([]rowcount.Range, len(ranges))
	for i, of := range ranges {
		if of.After != "" {
			only[i].After = rowcount.Key{of.After}
		}
		if of.To != "" {
			only[i].To = rowcount.Key{of.To}
		}
	}
	count, err := source.Count(ctx, table, shape, func(rows int64) { progress(rows, shape.EstimatedRows) }, only...)
	if err != nil {
		return noCount(err)
	}
	counted.take(shape, count, ranges)
	return nil
}

// take takes a table's count, whole or of ranges.
func (c *postgresCount) take(shape rowcount.TableShape, count rowcount.Count, ranges []keyRange) {
	c.shape, c.count = shape, count
	_, c.ordered = rowcount.OrderOf(shape.Key)
	switch {
	case len(ranges) > 0:
		c.ranges, c.rows = ranges, make([]int64, len(ranges))
		for _, piece := range count.Pieces {
			c.rows[piece.Range] += piece.Rows
		}
	case c.ordered:
		c.ranges, c.rows = cutRanges(count)
	default:
		c.ranges, c.rows = []keyRange{{}}, []int64{count.Rows()}
	}
}

// noCount is why a table could not be counted, if it is the table.
func noCount(err error) error {
	if not := (rowcount.NotCountable{}); errors.As(err, &not) {
		return noResult{Reason: not.Reason}
	}
	if errors.Is(err, rowcount.ErrTableChanged) {
		return tableChanged
	}
	return err
}

// passedOn waits until the source has read all the changes that committed
// so far: its slot confirms a position once the changes before it are in
// Kafka.
func (p *databases) passedOn(ctx context.Context, conn *pgx.Conn, slot string) error {
	limit := cmp.Or(p.passing, maxPassing)
	waiting, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	// A commit may be seen before its WAL is written, so the position is
	// where WAL is inserted.
	var position string
	if err := conn.QueryRow(waiting, "SELECT pg_current_wal_insert_lsn()::text").Scan(&position); err != nil {
		return err
	}
	for {
		var passed *bool
		err := conn.QueryRow(waiting, "SELECT (SELECT confirmed_flush_lsn >= $1::text::pg_lsn FROM pg_replication_slots WHERE slot_name = $2)", position, slot).Scan(&passed)
		if err == nil && passed != nil && *passed {
			return nil
		}
		if err == nil {
			err = sleep(waiting, time.Second)
		}
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case waiting.Err() != nil:
			return noResult{Reason: "The source did not pass on the table's latest changes within " + inWords(limit) + "."}
		case err != nil:
			return err
		}
	}
}

// inWords writes a duration in its largest whole unit.
func inWords(d time.Duration) string {
	for _, unit := range []struct {
		of   time.Duration
		name string
	}{{time.Hour, "hour"}, {time.Minute, "minute"}, {time.Second, "second"}} {
		if n := int64(d / unit.of); n > 0 && d%unit.of == 0 {
			if n == 1 {
				return "1 " + unit.name
			}
			return fmt.Sprintf("%d %ss", n, unit.name)
		}
	}
	return d.String()
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// offsetsSince returns a topic's ID, and for each partition the offset of
// its first message since a time, or its end if it has none. A table without
// a row or a change may not have a topic yet, which has no ID.
func offsetsSince(ctx context.Context, client *kgo.Client, topic string, since time.Time) (id string, offsets []int64, err error) {
	kafka, err := listTopics(ctx, client, []string{topic})
	if err != nil {
		return "", nil, err
	}
	state := kafka[topic]
	if !state.exists || state.err != nil {
		return "", nil, state.err
	}
	listed, err := kadm.NewClient(client).ListOffsetsAfterMilli(ctx, since.UnixMilli(), topic)
	if err != nil {
		return "", nil, err
	}
	offsets = make([]int64, len(state.partitions))
	for p := range offsets {
		offset, ok := listed.Lookup(topic, int32(p))
		if !ok || offset.Err != nil {
			return "", nil, fmt.Errorf("list the offset of partition %d of the topic %s by time: %w", p, topic, cmp.Or(offset.Err, errors.New("not listed")))
		}
		offsets[p] = offset.Offset
	}
	return state.id, offsets, nil
}

// comparer returns a comparer of a table's keys in the source's database,
// which connects for the first comparison, if there is one, once no other
// check is comparing.
func (p *databases) comparer(ctx context.Context, d Destination, shape rowcount.TableShape) (rowcount.Comparer, func()) {
	lazy := &lazyComparer{shape: shape, sleep: p.resting(), connect: func() (*pgx.Conn, error) {
		select {
		case p.comparing <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		conn, err := p.connect(ctx, d)
		if err != nil {
			<-p.comparing
		}
		return conn, err
	}}
	return lazy, func() {
		if lazy.conn != nil {
			_ = lazy.conn.Close(context.WithoutCancel(ctx))
			<-p.comparing
		}
	}
}

type lazyComparer struct {
	connect func() (*pgx.Conn, error)
	shape   rowcount.TableShape
	sleep   func(context.Context, time.Duration) error
	conn    *pgx.Conn
}

func (l *lazyComparer) AtOrBelow(ctx context.Context, comparisons []rowcount.Comparison) ([]bool, error) {
	if l.conn == nil {
		conn, err := l.connect()
		if err != nil {
			return nil, err
		}
		l.conn = conn
	}
	return rowcount.Source{Conn: l.conn, Sleep: l.sleep}.Comparer(l.shape).AtOrBelow(ctx, comparisons)
}
