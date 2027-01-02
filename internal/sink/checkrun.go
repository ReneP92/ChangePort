package sink

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ReneP92/changeport/internal/rowcount"
)

// A check counts a table's rows in Postgres and then in Snowflake, and
// compares the two, exactly, though both are written meanwhile
// (docs/snowflake.md, Row counts). Postgres is counted in pieces, each as of
// a moment of its own; Snowflake once, as of a position in the table's
// topic. The topic says what the pieces missed of the changes up to there.

// maxRanges is how many ranges of keys a check compares at most, to say
// where the counts differ.
const maxRanges = 100

// noResult is why a check ended without comparing anything.
type noResult struct {
	// Reason is why, in words for the customer.
	Reason string
}

func (n noResult) Error() string { return n.Reason }

// postgresCount is a table counted in Postgres, which any destination of
// the source compares its own count with.
type postgresCount struct {
	count rowcount.Count
	shape rowcount.TableShape
	// ranges are the ranges of keys the rows are also counted by, rows, in
	// rising order. Of a key whose order only Postgres knows, which is not
	// ordered, it is one with open ends, as of a small table.
	ordered bool
	ranges  []keyRange
	rows    []int64
	// topicID is the topic's, whose changes from from on the pieces may
	// have missed, by partition; Snowflake has every change they saw once
	// it has those before until.
	topicID     string
	from, until []int64
	// took is how long all of it took, with connecting and waiting for the
	// source.
	took time.Duration
}

// cutRanges cuts a whole count into ranges of about as many rows each, at
// most maxRanges, at the ends of its pieces.
func cutRanges(count rowcount.Count) (ranges []keyRange, rows []int64) {
	share := count.Rows()/maxRanges + 1
	current, counted := keyRange{}, int64(0)
	for _, piece := range count.Pieces {
		counted += piece.Rows
		if piece.Last == nil || counted < share {
			continue
		}
		current.To = piece.Last[0]
		ranges, rows = append(ranges, current), append(rows, counted)
		current, counted = keyRange{After: current.To}, 0
	}
	return append(ranges, current), append(rows, counted)
}

// rangeDifference is a range of keys whose counts differ.
type rangeDifference struct {
	keyRange
	Postgres, Snowflake int64
}

// comparison is a table's two counts compared.
type comparison struct {
	Postgres, Snowflake int64
	// At is when they were compared.
	At time.Time
	// Ranges are the ranges that differ, if the key has ranges.
	Ranges []rangeDifference
	// Saved says a copy of the warehouse table was saved.
	Saved bool
}

// difference is how many rows Snowflake has more than Postgres.
func (c comparison) difference() int64 { return c.Snowflake - c.Postgres }

// warehouse is what a check needs of a destination's account (Session).
type warehouse interface {
	countRows(ctx context.Context, warehouseTable string) (rows int64, at Position, err error)
	rangedColumn(ctx context.Context, warehouseTable string, key []rowcount.KeyColumn) (rangedColumn, bool, error)
	countRanges(ctx context.Context, warehouseTable string, column rangedColumn, ranges []keyRange) (rows []int64, at Position, err error)
	resyncRows(ctx context.Context, warehouseTable string) (live, attempt *offsetsRow, err error)
	hidesRows(ctx context.Context, warehouseTable string, columns ...string) (name string, err error)
	saveCounted(ctx context.Context, warehouseTable string) error
	dropCounted(ctx context.Context, warehouseTable string) error
}

// postgres is what a check needs of a source's database.
type postgres interface {
	// count counts a table, or only some ranges of its keys.
	count(ctx context.Context, d Destination, t DestinationTable, ranges []keyRange, progress func(rows, estimated int64)) (*postgresCount, error)
	// describe returns a table's key and partitions.
	describe(ctx context.Context, d Destination, t DestinationTable) (rowcount.TableShape, error)
	// comparer compares a table's keys; it connects once it has to.
	comparer(ctx context.Context, d Destination, shape rowcount.TableShape) (comparer rowcount.Comparer, closeIt func())
}

// checker runs checks.
type checker struct {
	kafka    []kgo.Opt
	decoder  *Decoder
	postgres postgres
	// hold keeps the sink from changing a warehouse table until released
	// (Engine.holdTable).
	hold   func(d Destination, warehouseTable string) (release func())
	logger *slog.Logger
	// pollTimeout is how long a read waits for a record it knows is there;
	// 30 seconds by default.
	pollTimeout time.Duration

	// turn has a token while a table is being counted in Postgres, of all
	// sources one at a time.
	turn     chan struct{}
	turnOnce sync.Once
	counts   map[string]*sharedCount
}

// takeTurn waits until no other table is being counted in Postgres.
func (c *checker) takeTurn(ctx context.Context) (release func(), err error) {
	c.turnOnce.Do(func() { c.turn = make(chan struct{}, 1) })
	select {
	case c.turn <- struct{}{}:
		return func() { <-c.turn }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// sharedCount is a table's latest count in Postgres, and the destinations
// that have compared it.
type sharedCount struct {
	count *postgresCount
	used  map[string]bool
}

// shareFor is how long a count serves the source's other destinations.
// However old, it is exact, as the topic's changes bring it up to date.
const shareFor = time.Hour

// countPostgres counts a table in Postgres once it is its turn, or returns
// the count another destination of the source just had made.
func (c *checker) countPostgres(ctx context.Context, d Destination, t DestinationTable, progress func(rows, estimated int64)) (*postgresCount, error) {
	release, err := c.takeTurn(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	maps.DeleteFunc(c.counts, func(_ string, shared *sharedCount) bool { return time.Since(shared.count.count.EndedAt) > shareFor })
	topic := d.topic(t)
	if shared, ok := c.counts[topic]; ok && !shared.used[d.Name] {
		shared.used[d.Name] = true
		return shared.count, nil
	}
	began := time.Now()
	count, err := c.postgres.count(ctx, d, t, nil, progress)
	if err != nil {
		return nil, err
	}
	count.took = time.Since(began)
	if c.counts == nil {
		c.counts = map[string]*sharedCount{}
	}
	c.counts[topic] = &sharedCount{count: count, used: map[string]bool{d.Name: true}}
	return count, nil
}

// checkRun is a check of one table for one destination, whose rows in
// Postgres are counted.
type checkRun struct {
	checker     *checker
	destination Destination
	table       DestinationTable
	count       *postgresCount
	// known is the difference that is no news, by which the check ends as
	// one that matches does.
	known int64
	// keepsCopy says the table's saved copy is an earlier difference's,
	// which this check's does not replace.
	keepsCopy bool
	// naming writes the saved copy's name into the status.
	naming func(ctx context.Context) error
	// resyncs returns the table's resync request as it is now.
	resyncs func() string
	// landed is where the table last caught up to, as far as the engine
	// says: the position of one that no change has merged into yet.
	landed Position
	// first is, of a second count, what the first one found, and request
	// the resync the warehouse table had last then.
	first   *comparison
	request string
	// all are the first count's ranges, by which a second count of some
	// still gives the whole table's rows.
	all []rangeDifference
}

// ready reports whether a position has every change that the count of
// Postgres saw, so that Snowflake can be counted.
func (r *checkRun) ready(at Position) bool {
	return at.TopicID != r.count.topicID || len(at.Partitions) == len(r.count.until) && behind(at.nexts(), r.count.until) < 0
}

// compare counts the warehouse table and compares the counts. When they
// differ for the first time, it saves a copy of the warehouse table and
// finds the ranges that differ, and the caller counts again (again).
func (r *checkRun) compare(ctx context.Context, w warehouse) (comparison, error) {
	name := r.table.Warehouse
	column, ranged := rangedColumn{}, false
	if r.count.ordered {
		var err error
		if column, ranged, err = w.rangedColumn(ctx, name, r.count.shape.Key); err != nil {
			return comparison{}, err
		}
	}
	var reads []string
	if ranged {
		reads = append(reads, column.name)
	}
	policy, err := w.hidesRows(ctx, name, reads...)
	if err != nil {
		return comparison{}, err
	}
	if policy != "" {
		return comparison{}, noResult{Reason: fmt.Sprintf("The policy %s on the warehouse table hides rows or values from Changeport's role, so Changeport cannot count them.", policy)}
	}
	tally := r.newTally(ctx)
	defer tally.close()
	if r.first != nil && len(r.first.Ranges) > 0 {
		if !ranged {
			return comparison{}, noResult{Reason: "The type of the warehouse table's key changed."}
		}
		return r.confirmRanges(ctx, w, column, tally)
	}

	live, _, err := w.resyncRows(ctx, name)
	if err != nil {
		return comparison{}, err
	}
	rows, at := int64(0), r.landed
	if live != nil {
		if rows, at, err = w.countRows(ctx, name); err != nil {
			return comparison{}, err
		}
	}
	result := comparison{Snowflake: rows, Saved: r.first != nil && r.first.Saved}
	if err := r.undisturbed(ctx, w, at); err != nil {
		return comparison{}, err
	}
	if err := tally.readTo(ctx, at); err != nil {
		return comparison{}, err
	}
	result.Postgres = sum(tally.rows())
	switch {
	case r.first != nil:
		return r.confirmed(ctx, w, result), nil
	case result.difference() == r.known:
		return result, nil
	}

	if !r.keepsCopy {
		// Whatever ends the check after it, a copy the status names is
		// dropped.
		if err := r.naming(ctx); err != nil {
			return comparison{}, fmt.Errorf("naming the saved copy of %s: %w", name, err)
		}
		release := r.checker.hold(r.destination, name)
		err := w.saveCounted(ctx, name)
		release()
		if err != nil {
			r.log().Warn("could not save a copy of a table whose row counts differ", "error", err.Error())
			// An earlier difference's would pass for this one's.
			if err := w.dropCounted(ctx, name); err != nil {
				r.log().Warn("could not drop the saved copy of a table", "error", err.Error())
			}
		} else {
			result.Saved = true
		}
	}
	if !ranged {
		return result, nil
	}
	counted, at, err := w.countRanges(ctx, name, column, r.count.ranges)
	if err != nil {
		return comparison{}, err
	}
	if err := tally.readTo(ctx, at); err != nil {
		return comparison{}, err
	}
	r.all = make([]rangeDifference, len(counted))
	for i, postgres := range tally.rows() {
		r.all[i] = rangeDifference{r.count.ranges[i], postgres, counted[i]}
	}
	result.Ranges = differing(r.all)
	r.log().Info("a table's row counts differ; counting again", "postgres", result.Postgres, "snowflake", result.Snowflake, "ranges", len(result.Ranges))
	return result, nil
}

// confirmRanges compares a second count of only the ranges that differed in
// the first, whose counts of the others stand.
func (r *checkRun) confirmRanges(ctx context.Context, w warehouse, column rangedColumn, tally *tally) (comparison, error) {
	counted, at, err := w.countRanges(ctx, r.table.Warehouse, column, r.count.ranges)
	if err != nil {
		return comparison{}, err
	}
	result := comparison{Saved: r.first.Saved}
	if err := r.undisturbed(ctx, w, at); err != nil {
		return comparison{}, err
	}
	if err := tally.readTo(ctx, at); err != nil {
		return comparison{}, err
	}
	again := map[keyRange]rangeDifference{}
	for i, postgres := range tally.rows() {
		again[r.count.ranges[i]] = rangeDifference{r.count.ranges[i], postgres, counted[i]}
	}
	all := slices.Clone(r.all)
	for i, of := range all {
		if counted, ok := again[of.keyRange]; ok {
			all[i] = counted
		}
		result.Postgres += all[i].Postgres
		result.Snowflake += all[i].Snowflake
	}
	result.Ranges = differing(all)
	return r.confirmed(ctx, w, result), nil
}

// confirmed ends a second count: when its counts do not differ, the first
// was wrong, which is a fault of ours, and the copy it saved is dropped.
func (r *checkRun) confirmed(ctx context.Context, w warehouse, result comparison) comparison {
	if result.difference() != r.known {
		r.log().Warn("a table's row counts differ", "postgres", result.Postgres, "snowflake", result.Snowflake, "known", r.known)
		return result
	}
	r.log().Error("a table's row counts differed at first and not when counted again", "first_postgres", r.first.Postgres, "first_snowflake", r.first.Snowflake,
		"postgres", result.Postgres, "snowflake", result.Snowflake)
	result.Ranges = nil
	if result.Saved {
		if err := w.dropCounted(ctx, r.table.Warehouse); err != nil {
			r.log().Warn("could not drop the saved copy of a table", "error", err.Error())
			return result
		}
		result.Saved = false
	}
	return result
}

func (r *checkRun) log() *slog.Logger {
	return r.checker.logger.With("destination", r.destination.Name, "table", r.table.Table.String())
}

// again counts Postgres a second time, after a comparison that differed:
// the ranges that did, or the whole table if it has none.
func (r *checkRun) again(ctx context.Context, first comparison, progress func(rows, estimated int64)) (*checkRun, error) {
	ranges := make([]keyRange, len(first.Ranges))
	for i, of := range first.Ranges {
		ranges[i] = of.keyRange
	}
	release, err := r.checker.takeTurn(ctx)
	if err != nil {
		return nil, err
	}
	count, err := r.checker.postgres.count(ctx, r.destination, r.table, ranges, progress)
	release()
	if err != nil {
		return nil, err
	}
	if !slices.Equal(count.shape.Key, r.count.shape.Key) || count.topicID != r.count.topicID || count.shape.Partitions.Note() != r.count.shape.Partitions.Note() {
		return nil, tableChanged
	}
	second := *r
	second.count, second.first = count, &first
	return &second, nil
}

// undisturbed ends the check if the topic was made again, or a resync is
// under way, asked for, or was done since the first count: it must not
// compare the table's old rows with the new.
func (r *checkRun) undisturbed(ctx context.Context, w warehouse, at Position) error {
	if at.TopicID != r.count.topicID {
		return tableChanged
	}
	if !r.ready(at) {
		return fmt.Errorf("the warehouse table %s is at %v, before %v, which its check waited for", r.table.Warehouse, at.nexts(), r.count.until)
	}
	live, attempt, err := w.resyncRows(ctx, r.table.Warehouse)
	if err != nil {
		return err
	}
	done := ""
	if live != nil {
		done = live.Request
	}
	asked := r.resyncs()
	// One that failed left the table as it was.
	failed := attempt != nil && attempt.Failed != ""
	waits := asked != "" && asked != done && (!failed || asked != attempt.Request)
	if attempt != nil && !failed || live.startingInPlace() || waits || r.first != nil && done != r.request {
		return noResult{Reason: "The table is being resynced."}
	}
	r.request = done
	return nil
}

var tableChanged = noResult{Reason: "The table changed while it was counted."}

// differing returns the ranges whose counts differ.
func differing(ranges []rangeDifference) []rangeDifference {
	var differ []rangeDifference
	for _, of := range ranges {
		if of.Postgres != of.Snowflake {
			differ = append(differ, of)
		}
	}
	return differ
}

func sum(counts []int64) int64 {
	var total int64
	for _, n := range counts {
		total += n
	}
	return total
}

// tally adds the changes that the pieces missed to their counts, range by
// range, as it reads them from the topic.
type tally struct {
	run     *checkRun
	order   rowcount.Order
	ranged  bool
	ledgers []*rowcount.Ledger
	next    []int64
	close   func()
}

func (r *checkRun) newTally(ctx context.Context) *tally {
	t := &tally{run: r, next: slices.Clone(r.count.from), close: func() {}}
	var comparer rowcount.Comparer
	if t.order, t.ranged = rowcount.OrderOf(r.count.shape.Key); t.ranged {
		comparer = t.order
	} else {
		comparer, t.close = r.checker.postgres.comparer(ctx, r.destination, r.count.shape)
	}
	for range r.count.ranges {
		t.ledgers = append(t.ledgers, rowcount.NewLedger(r.count.count, comparer))
	}
	return t
}

// rows are the ranges' rows in Postgres, with the changes read.
func (t *tally) rows() []int64 {
	rows := slices.Clone(t.run.count.rows)
	for i, ledger := range t.ledgers {
		rows[i] += ledger.Missed()
	}
	return rows
}

// add adds changes to the ledgers of their ranges, and leaves out those of
// none.
func (t *tally) add(ctx context.Context, changes []rowcount.Change) error {
	if !t.ranged {
		return t.ledgers[0].Add(ctx, changes)
	}
	byRange := make([][]rowcount.Change, len(t.ledgers))
	for _, change := range changes {
		i, ok, err := t.rangeOf(change.Key[0])
		if err != nil {
			return err
		}
		if ok {
			byRange[i] = append(byRange[i], change)
		}
	}
	for i, changes := range byRange {
		if len(changes) == 0 {
			continue
		}
		if err := t.ledgers[i].Add(ctx, changes); err != nil {
			return err
		}
	}
	return nil
}

// rangeOf returns the range a key is in, if it is in one.
func (t *tally) rangeOf(key string) (int, bool, error) {
	ranges := t.run.count.ranges
	var failed error
	i, _ := slices.BinarySearchFunc(ranges, key, func(of keyRange, key string) int {
		if of.To == "" {
			return 0
		}
		order, err := t.order.Compare(of.To, key)
		failed = cmp.Or(failed, err)
		return order
	})
	if failed != nil || i == len(ranges) {
		return 0, false, failed
	}
	if ranges[i].After == "" {
		return i, true, nil
	}
	order, err := t.order.Compare(key, ranges[i].After)
	return i, order > 0, err
}

// maxTallied is how many changes a tally adds at a time.
const maxTallied = 10_000

// readTo reads the topic on to a position, and adds its changes.
func (t *tally) readTo(ctx context.Context, at Position) error {
	r := t.run
	ends := at.nexts()
	if behind(t.next, ends) < 0 {
		return nil
	}
	consume := map[int32]kgo.Offset{}
	for p := range t.next {
		if t.next[p] < ends[p] {
			consume[int32(p)] = kgo.NewOffset().At(t.next[p])
		}
	}
	topic := r.destination.topic(r.table)
	client, err := kgo.NewClient(append(slices.Clone(r.checker.kafka),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: consume}), kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.KeepControlRecords(), kgo.FetchMaxBytes(8<<20))...)
	if err != nil {
		return err
	}
	defer client.Close()
	kafka, err := listTopics(ctx, client, []string{topic})
	if err != nil {
		return err
	}
	state := kafka[topic]
	switch {
	case !state.exists || state.id != r.count.topicID:
		return tableChanged
	case state.err != nil:
		return state.err
	}
	for p, partition := range state.partitions {
		if p < len(t.next) && t.next[p] < ends[p] && partition.start > t.next[p] {
			return retentionPassed
		}
	}
	timeout := cmp.Or(r.checker.pollTimeout, 30*time.Second)
	var changes []rowcount.Change
	for behind(t.next, ends) >= 0 {
		pollCtx, cancel := context.WithTimeout(ctx, timeout)
		fetches := client.PollFetches(pollCtx)
		stalled := pollCtx.Err() != nil
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if stalled {
			return fmt.Errorf("the topic %s gave no records after the offsets %v within %s, though it has them to %v", topic, t.next, timeout, ends)
		}
		if err := fetches.Err(); err != nil {
			return fmt.Errorf("read the topic %s: %w", topic, err)
		}
		for _, record := range fetches.Records() {
			p := record.Partition
			if int(p) >= len(t.next) || record.Offset < t.next[p] || record.Offset >= ends[p] {
				continue
			}
			t.next[p] = record.Offset + 1
			if record.Attrs.IsControl() {
				continue
			}
			change, ok, err := r.change(ctx, state, record)
			if err != nil {
				return err
			}
			if ok {
				changes = append(changes, change)
			}
			if len(changes) == maxTallied {
				if err := t.add(ctx, changes); err != nil {
					return err
				}
				changes = changes[:0]
			}
		}
	}
	return t.add(ctx, changes)
}

var retentionPassed = noResult{Reason: "The source's topics no longer hold the changes made since the count began. Keep their messages for longer, or land changes more often."}

// change reads a record as a row added or taken away, or returns false for
// one that is neither: an update, or a row that a snapshot read, which the
// table has. A changed key comes as a delete and an insert.
func (r *checkRun) change(ctx context.Context, topic topicState, record *kgo.Record) (rowcount.Change, bool, error) {
	if r.table.skips(topic.id, record.Partition, record.Offset) {
		return rowcount.Change{}, false, nil
	}
	change, ok, err := r.checker.decoder.Decode(ctx, Place{Partition: record.Partition, Offset: record.Offset, Partitioned: topic.partitioned()}, record.Key, record.Value, record.Headers)
	if err != nil || !ok {
		return rowcount.Change{}, false, err
	}
	var delta int64
	switch change.Op {
	case OpTruncate:
		return rowcount.Change{}, false, tableChanged
	case OpCreate:
		delta = 1
	case OpDelete:
		delta = -1
	default:
		return rowcount.Change{}, false, nil
	}
	if change.XID == 0 {
		return rowcount.Change{}, false, fmt.Errorf("the change at offset %d says no transaction", record.Offset)
	}
	fields := make([]string, len(change.Table.Key))
	for i, column := range change.Table.Key {
		fields[i] = change.Table.Fields[column]
	}
	key, err := rowcount.KeyOf(r.count.shape, fields, change.Row)
	if errors.Is(err, rowcount.ErrTableChanged) {
		return rowcount.Change{}, false, tableChanged
	}
	return rowcount.Change{XID: change.XID, Delta: delta, Key: key}, err == nil, err
}
