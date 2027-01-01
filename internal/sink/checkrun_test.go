package sink

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReneP92/changeport/internal/rowcount"
)

// counting plays the source's Postgres: it counts the simulated table in
// pieces, each of which sees the transactions committed by then.
type counting struct {
	source *source
	// size is how many rows a piece has; 10 by default.
	size int
	// from is how many of the topic's messages were written more than 10
	// minutes before the count.
	from int64
	// before, if set, runs before each piece, and after once all are
	// counted, as the customer's writes meanwhile.
	before func(piece int)
	after  func()
	// unordered has the keys compared by comparer, as texts are.
	unordered bool
	// counts are the ranges of each count made; while one may be made, begun
	// says how many were.
	mu     sync.Mutex
	counts [][]keyRange
	err    error
	// partitions are the table's, asked for described times.
	partitions rowcount.Partitions
	described  int
}

func (c *counting) begun() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.counts)
}

func (c *counting) count(_ context.Context, _ Destination, _ DestinationTable, ranges []keyRange, progress func(rows, estimated int64)) (*postgresCount, error) {
	c.mu.Lock()
	c.counts = append(c.counts, ranges)
	c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	shape := rowcount.TableShape{Key: []rowcount.KeyColumn{{Name: "id", Type: "int8"}}, Partitions: c.partitions}
	counted := rowcount.Count{StartedAt: time.Now(), Partitions: c.partitions}
	size := max(c.size, 1)
	if c.size == 0 {
		size = 10
	}
	spans := ranges
	if len(spans) == 0 {
		spans = []keyRange{{}}
	}
	for i, span := range spans {
		for after := span.After; ; {
			if c.before != nil {
				c.before(len(counted.Pieces))
			}
			piece := rowcount.Piece{Range: i, Snapshot: rowcount.Snapshot{Xmin: uint64(c.source.xid) + 1, Xmax: uint64(c.source.xid) + 1}}
			var last int64
			for _, id := range slices.Sorted(maps.Keys(c.source.rows)) {
				if piece.Rows == int64(size) || !within(id, keyRange{After: after, To: span.To}) {
					continue
				}
				piece.Rows, last = piece.Rows+1, id
			}
			ended := piece.Rows < int64(size)
			switch {
			case !ended:
				piece.Last = rowcount.Key{strconv.FormatInt(last, 10)}
			case span.To != "":
				piece.Last = rowcount.Key{span.To}
			}
			counted.Pieces = append(counted.Pieces, piece)
			progress(counted.Rows(), 100)
			if ended {
				break
			}
			after = piece.Last[0]
		}
	}
	counted.EndedAt = time.Now()
	if c.after != nil {
		c.after()
	}
	result := &postgresCount{topicID: c.source.topicID(), from: []int64{c.from}, until: []int64{end(c.source.t, c.source)}}
	result.take(shape, counted, ranges)
	if c.unordered {
		result.ordered, result.ranges, result.rows = false, []keyRange{{}}, []int64{counted.Rows()}
	}
	return result, nil
}

func (c *counting) describe(context.Context, Destination, DestinationTable) (rowcount.TableShape, error) {
	c.described++
	return rowcount.TableShape{Partitions: c.partitions}, c.err
}

func (c *counting) comparer(context.Context, Destination, rowcount.TableShape) (rowcount.Comparer, func()) {
	order, _ := rowcount.OrderOf([]rowcount.KeyColumn{{Type: "int8"}})
	return order, func() {}
}

func within(id int64, of keyRange) bool {
	after, err1 := strconv.ParseInt(of.After, 10, 64)
	to, err2 := strconv.ParseInt(of.To, 10, 64)
	return (err1 != nil || id > after) && (err2 != nil || id <= to)
}

// account plays the destination's account: its warehouse table has what the
// topic's changes before at make, but for lost rows, and with extra ones.
type account struct {
	source      *source
	at          int64
	lost, extra map[int64]bool
	// counted runs after each count, as what happens next meanwhile.
	counted func(n int)
	n       int
	// saved are the rows of the saved copy, nil for none, and saving why
	// none can be made.
	saved    []int64
	saves    int
	saving   error
	policies map[string]string
	live     offsetsRow
	// unmade says no change has merged, so that the table does not exist.
	unmade  bool
	attempt *offsetsRow
	topicID string
	ranged  bool
	// copying is called before a copy is saved.
	copying func()
}

func (a *account) rows() []int64 {
	rows := maps.Clone(a.extra)
	if rows == nil {
		rows = map[int64]bool{}
	}
	for _, l := range a.source.log {
		if l.change == nil || l.offset >= a.at {
			continue
		}
		switch l.change.op {
		case OpTruncate:
			clear(rows)
		case OpDelete:
			delete(rows, l.change.id)
		default:
			rows[l.change.id] = true
		}
	}
	for id := range a.lost {
		delete(rows, id)
	}
	return slices.Sorted(maps.Keys(rows))
}

func (a *account) position() Position {
	at := onePartition(notesTopic, a.at, -1)
	at.TopicID = a.topicID
	return at
}

func (a *account) countRanges(_ context.Context, _ string, _ rangedColumn, ranges []keyRange) ([]int64, Position, error) {
	rows, at := make([]int64, len(ranges)), a.position()
	for _, id := range a.rows() {
		for i, of := range ranges {
			if within(id, of) {
				rows[i]++
			}
		}
	}
	a.n++
	if a.counted != nil {
		a.counted(a.n)
	}
	return rows, at, nil
}

func (a *account) countRows(ctx context.Context, table string) (int64, Position, error) {
	rows, at, err := a.countRanges(ctx, table, rangedColumn{}, []keyRange{{}})
	return rows[0], at, err
}

func (a *account) rangedColumn(context.Context, string, []rowcount.KeyColumn) (rangedColumn, bool, error) {
	return rangedColumn{name: "ID", kind: "int8"}, a.ranged, nil
}

func (a *account) resyncRows(context.Context, string) (live, attempt *offsetsRow, err error) {
	if a.unmade {
		return nil, a.attempt, nil
	}
	return &a.live, a.attempt, nil
}

func (a *account) hidesRows(_ context.Context, _ string, columns ...string) (string, error) {
	for _, column := range append(columns, "") {
		if policy := a.policies[column]; policy != "" {
			return policy, nil
		}
	}
	return "", nil
}

func (a *account) saveCounted(context.Context, string) error {
	if a.copying != nil {
		a.copying()
	}
	if a.saving == nil {
		a.saves++
		a.saved = a.rows()
	}
	return a.saving
}

func (a *account) dropCounted(context.Context, string) error {
	a.saved = nil
	return nil
}

// topicID is the ID of the source's topic.
func (s *source) topicID() string {
	s.t.Helper()
	topics, err := listTopics(s.context(), s.producer, []string{notesTopic})
	if err != nil {
		s.t.Fatal(err)
	}
	return topics[notesTopic].id
}

// checking is a check of the simulated source's table.
type checking struct {
	*checker
	source   *source
	postgres *counting
	account  *account
	table    DestinationTable
	known    int64
	request  string
	log      bytes.Buffer
}

// newChecking is a check of a table of ids 1 to rows, all landed.
func newChecking(t *testing.T, rows int64) *checking {
	t.Helper()
	s := newSource(t)
	var changes []change
	for id := int64(1); id <= rows; id++ {
		changes = append(changes, insert(id, "a"))
	}
	s.poll(changes...)
	return newCheckingOf(t, s)
}

func newCheckingOf(t *testing.T, s *source) *checking {
	t.Helper()
	c := &checking{source: s, postgres: &counting{source: s}, table: DestinationTable{Table: notesTable, Warehouse: "NOTES"}}
	c.account = &account{source: s, topicID: s.topicID(), ranged: true, lost: map[int64]bool{}, extra: map[int64]bool{}}
	c.checker = &checker{
		kafka: s.kafka(), decoder: &Decoder{Schemas: s.registry()}, postgres: c.postgres, pollTimeout: 5 * time.Second,
		hold: func(Destination, string) func() { return func() {} }, logger: slog.New(slog.NewTextHandler(&c.log, nil)),
	}
	return c
}

func noProgress(int64, int64) {}

// start counts Postgres.
func (c *checking) start(t *testing.T) *checkRun {
	t.Helper()
	d := Destination{Name: "notes", Source: "app"}
	count, err := c.countPostgres(t.Context(), d, c.table, noProgress)
	if err != nil {
		t.Fatal(err)
	}
	return &checkRun{
		checker: c.checker, destination: d, table: c.table, count: count, known: c.known, resyncs: func() string { return c.request },
		naming: func(context.Context) error { return nil },
	}
}

// land has Snowflake take the topic's changes up to its end.
func (c *checking) land(t *testing.T, run *checkRun) {
	t.Helper()
	c.account.at = end(t, c.source)
	if !run.ready(c.account.position()) {
		t.Fatal("the count is not ready though everything landed")
	}
}

// once lands everything and compares.
func (c *checking) once(t *testing.T, run *checkRun) comparison {
	t.Helper()
	c.land(t, run)
	result, err := run.compare(t.Context(), c.account)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func wantCounts(t *testing.T, got comparison, postgres, snowflake int64, ranges ...rangeDifference) {
	t.Helper()
	if got.Postgres != postgres || got.Snowflake != snowflake || !slices.Equal(got.Ranges, ranges) {
		t.Errorf("%d rows in Postgres and %d in Snowflake, differing in %v, want %d and %d, in %v", got.Postgres, got.Snowflake, got.Ranges, postgres, snowflake, ranges)
	}
}

func TestCountsMatchWhateverIsWrittenMeanwhile(t *testing.T) {
	c := newChecking(t, 95)
	// Changes before, in and after the pieces' ranges, whose first pieces
	// see some: none may be counted twice or not at all.
	next := int64(1000)
	c.postgres.before = func(piece int) {
		next++
		c.source.poll(insert(next, "late"), insert(-next, "early"))
		at := int64(piece*10 + 5)
		if c.source.rows[at] != nil {
			c.source.poll(remove(at), update(at+1, "b"))
		}
		if back := at - 30; back > 0 && back < 95 && c.source.rows[back] == nil {
			c.source.poll(insert(back, "back"), remove(-next))
		}
	}
	c.postgres.after = func() { c.source.poll(insert(5000, "after"), remove(1)) }
	run := c.start(t)
	if run.ready(onePartition(notesTopic, end(t, c.source)-1, -1)) != true {
		t.Error("another topic's position does not end the wait")
	}
	early := c.account.position()
	early.Partitions[0].Next = run.count.until[0] - 1
	if run.ready(early) {
		t.Error("the count is ready before everything it saw landed")
	}
	// What is written after the count, and lands, and what does not.
	c.source.poll(insert(6000, "landed"))
	c.land(t, run)
	c.source.poll(insert(7000, "not landed"), insert(7001, "not landed"))
	result, err := run.compare(t.Context(), c.account)
	if err != nil {
		t.Fatal(err)
	}
	want := int64(len(c.account.rows()))
	wantCounts(t, result, want, want)
	if c.account.saved != nil || result.Saved || len(run.count.ranges) < 5 {
		t.Errorf("a match saved %v, of %d ranges", c.account.saved, len(run.count.ranges))
	}
}

// Messages from before the count that its first piece saw are left out, as
// are rows a snapshot read and the tombstones.
func TestWhatThePiecesSawIsNotAddedAgain(t *testing.T) {
	c := newChecking(t, 30)
	c.source.poll(remove(3), remove(4))
	c.source.poll(read(5, "a"), read(6, "a"))
	run := c.start(t)
	wantCounts(t, c.once(t, run), 28, 28)
}

func TestADifferenceIsFoundInItsRange(t *testing.T) {
	for _, test := range []struct {
		name        string
		lost, extra []int64
		want        []rangeDifference
	}{
		{"missing", []int64{11, 12, 13}, nil, []rangeDifference{{keyRange{"10", "20"}, 10, 7}}},
		{"too many", nil, []int64{101, 102}, []rangeDifference{{keyRange{After: "90"}, 5, 7}}},
		{"both", []int64{1, 2, 41}, []int64{-7}, []rangeDifference{{keyRange{To: "10"}, 10, 9}, {keyRange{"40", "50"}, 10, 9}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := newChecking(t, 95)
			for _, id := range test.lost {
				c.account.lost[id] = true
			}
			for _, id := range test.extra {
				c.account.extra[id] = true
			}
			snowflake := 95 - int64(len(test.lost)) + int64(len(test.extra))
			run := c.start(t)
			first := c.once(t, run)
			wantCounts(t, first, 95, snowflake, test.want...)
			if !first.Saved || int64(len(c.account.saved)) != snowflake {
				t.Errorf("the copy has the rows %v", c.account.saved)
			}

			// The second count is of those ranges, while others change.
			c.source.poll(insert(200, "z"), remove(60), remove(45), insert(-50, "y"))
			second, err := run.again(t.Context(), first, noProgress)
			if err != nil {
				t.Fatal(err)
			}
			var ranges []keyRange
			for _, of := range test.want {
				ranges = append(ranges, of.keyRange)
			}
			if !slices.Equal(c.postgres.counts[1], ranges) {
				t.Errorf("counted %v again, want %v", c.postgres.counts[1], ranges)
			}
			// In and between the ranges, which no piece saw.
			c.source.poll(remove(5), remove(15), remove(30), remove(44), remove(70), insert(300, "x"))
			confirmed := c.once(t, second)
			if confirmed.difference() != first.difference() || !confirmed.Saved || len(confirmed.Ranges) != len(test.want) {
				t.Errorf("confirmed %+v, want the difference of %+v", confirmed, first)
			}
		})
	}
}

// Ranges are counted after the whole table, and may have taken more changes
// by then.
func TestChangesBetweenTheTableAndItsRanges(t *testing.T) {
	c := newChecking(t, 95)
	c.account.lost[12] = true
	c.account.counted = func(n int) {
		if n == 1 {
			c.source.poll(insert(300, "z"), remove(33))
			c.account.at = end(t, c.source)
		}
	}
	wantCounts(t, c.once(t, c.start(t)), 95, 94, rangeDifference{keyRange{"10", "20"}, 10, 9})
}

func TestAFirstCountThatWasWrongIsAMatch(t *testing.T) {
	c := newChecking(t, 95)
	c.account.lost[12] = true
	run := c.start(t)
	first := c.once(t, run)
	delete(c.account.lost, 12)
	second, err := run.again(t.Context(), first, noProgress)
	if err != nil {
		t.Fatal(err)
	}
	result := c.once(t, second)
	wantCounts(t, result, 95, 95)
	if result.Saved || c.account.saved != nil {
		t.Errorf("the copy stays: %v", c.account.saved)
	}
	if log := c.log.String(); strings.Count(log, "level=ERROR") != 1 || !strings.Contains(log, "first_postgres=95 first_snowflake=94 postgres=95 snowflake=95") {
		t.Errorf("the log is\n%s", log)
	}
}

func TestAKeyWithoutRangesIsCountedTwiceAsAWhole(t *testing.T) {
	c := newChecking(t, 95)
	c.postgres.unordered = true
	c.account.lost[12] = true
	run := c.start(t)
	first := c.once(t, run)
	wantCounts(t, first, 95, 94)
	c.source.poll(insert(200, "z"))
	second, err := run.again(t.Context(), first, noProgress)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.postgres.counts[1]) != 0 {
		t.Errorf("counted only %v again", c.postgres.counts[1])
	}
	result := c.once(t, second)
	wantCounts(t, result, 96, 95)
	if !result.Saved || len(c.account.saved) != 94 {
		t.Errorf("the copy has %d rows", len(c.account.saved))
	}
}

func TestAKnownDifferenceEndsTheCheck(t *testing.T) {
	c := newChecking(t, 95)
	c.known = -2
	c.account.lost[12], c.account.lost[50] = true, true
	wantCounts(t, c.once(t, c.start(t)), 95, 93)
	if c.account.saved != nil {
		t.Error("a known difference saved a copy")
	}
	c.account.lost[51] = true
	c.known = -2
	run := c.start(t)
	first := c.once(t, run)
	if first.difference() != -3 || !first.Saved {
		t.Errorf("another difference than the known one gives %+v", first)
	}
	delete(c.account.lost, 51)
	second, err := run.again(t.Context(), first, noProgress)
	if err != nil {
		t.Fatal(err)
	}
	if result := c.once(t, second); result.difference() != -2 || result.Saved || c.account.saved != nil {
		t.Errorf("counted again, the known difference gives %+v", result)
	}
}

func TestACheckGoesOnWithoutACopy(t *testing.T) {
	c := newChecking(t, 95)
	c.account.lost[12] = true
	c.account.saving = errors.New("the table changed")
	wantFirst := rangeDifference{keyRange{"10", "20"}, 10, 9}
	first := c.once(t, c.start(t))
	wantCounts(t, first, 95, 94, wantFirst)
	if first.Saved {
		t.Error("a copy that could not be made is said to be saved")
	}
	// An earlier difference's copy stays as it is.
	c.account.saving, c.account.saved = nil, []int64{1}
	run := c.start(t)
	run.keepsCopy = true
	if first := c.once(t, run); first.Saved || !slices.Equal(c.account.saved, []int64{1}) {
		t.Errorf("an earlier copy now has %v, %+v", c.account.saved, first)
	}
}

func TestChecksWithoutAResult(t *testing.T) {
	const resynced, changed = "The table is being resynced.", "The table changed while it was counted."
	for _, test := range []struct {
		name string
		// after runs once Postgres is counted, and between once the first
		// counts differed.
		after, between func(t *testing.T, c *checking)
		reason         string
	}{
		{"a truncate", func(_ *testing.T, c *checking) { c.source.poll(truncate(), insert(1, "a")) }, nil, changed},
		{"a topic made again", func(_ *testing.T, c *checking) {
			c.source.remake()
			c.source.poll(insert(1, "a"))
			c.account.topicID = c.source.topicID()
		}, nil, changed},
		{"a resync asked for", func(_ *testing.T, c *checking) { c.request = "2026-12-31T10:00:00Z" }, nil, resynced},
		{"a resync under way", func(_ *testing.T, c *checking) { c.account.attempt = &offsetsRow{} }, nil, resynced},
		{"a resync in place", func(_ *testing.T, c *checking) {
			c.account.live = offsetsRow{Request: startKey(0), ResyncFrom: []int64{0}}
			c.request = "x"
		}, nil, resynced},
		{"a resync asked for between the counts", nil, func(_ *testing.T, c *checking) { c.request = "2026-12-31T10:00:00Z" }, resynced},
		{"a resync done between the counts", nil, func(_ *testing.T, c *checking) {
			c.request, c.account.live.Request = "2026-12-31T10:00:00Z", "2026-12-31T10:00:00Z"
			clear(c.account.lost)
		}, resynced},
		{"a partition dropped between the counts", nil, func(_ *testing.T, c *checking) { c.postgres.partitions = rowcount.Partitions{{ID: 1}} }, changed},
		{"a topic that lost the changes", func(t *testing.T, c *checking) {
			c.source.poll(insert(400, "a"))
			c.source.dropFirst(end(t, c.source) - 1)
		}, nil, "The source's topics no longer hold the changes made since the count began. Keep their messages for longer, or land changes more often."},
		{
			"a policy on the table", func(_ *testing.T, c *checking) { c.account.policies = map[string]string{"": "TENANTS"} }, nil,
			"The policy TENANTS on the warehouse table hides rows or values from Changeport's role, so Changeport cannot count them.",
		},
		{
			"a policy on the key", func(_ *testing.T, c *checking) { c.account.policies = map[string]string{"ID": "SECRET"} }, nil,
			"The policy SECRET on the warehouse table hides rows or values from Changeport's role, so Changeport cannot count them.",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := newChecking(t, 95)
			c.account.lost[12] = true
			run := c.start(t)
			if test.after != nil {
				test.after(t, c)
			}
			c.land(t, run)
			result, err := run.compare(t.Context(), c.account)
			if test.between != nil {
				if err != nil {
					t.Fatal(err)
				}
				test.between(t, c)
				if run, err = run.again(t.Context(), result, noProgress); err == nil {
					c.land(t, run)
					_, err = run.compare(t.Context(), c.account)
				}
			}
			var none noResult
			if !errors.As(err, &none) || none.Reason != test.reason {
				t.Errorf("the check ended with %v (%+v), want %q", err, none, test.reason)
			}
		})
	}
}

// A resync that failed left the table as it was.
func TestAFailedResyncDoesNotEndACheck(t *testing.T) {
	c := newChecking(t, 95)
	c.request, c.account.attempt = "r1", &offsetsRow{Request: "r1", Failed: "The table has no primary key."}
	wantCounts(t, c.once(t, c.start(t)), 95, 95)
}

// Of a table no change of which has merged, Snowflake has no row, and no
// table either.
func TestATableThatNeverLandedHasNoRows(t *testing.T) {
	s := newSource(t)
	c := newCheckingOf(t, s)
	c.account.unmade = true
	s.abort(insert(1, "never"))
	run := c.start(t)
	run.landed = onePartition(notesTopic, end(t, s), -1)
	run.landed.TopicID = s.topicID()
	result, err := run.compare(t.Context(), c.account)
	if err != nil {
		t.Fatal(err)
	}
	wantCounts(t, result, 0, 0)
}

// A resync for another destination of the source reads the table's rows
// again, which adds none.
func TestAnotherDestinationsResyncDoesNotEndACheck(t *testing.T) {
	c := newChecking(t, 95)
	c.postgres.after = func() { c.source.poll(c.source.scanRows()...) }
	wantCounts(t, c.once(t, c.start(t)), 95, 95)
}

func TestAnotherKeyEndsACheck(t *testing.T) {
	c := newChecking(t, 95)
	run := c.start(t)
	c.source.poll(insert(200, "z"))
	run.count.shape.Key = []rowcount.KeyColumn{{Name: "number", Type: "int8"}}
	c.land(t, run)
	if _, err := run.compare(t.Context(), c.account); err != tableChanged { //nolint:errorlint // the value itself
		t.Errorf("a topic of another key gives %v", err)
	}
}

func TestTwoDestinationsShareAPostgresCount(t *testing.T) {
	c := newChecking(t, 95)
	count := func(destination string) *postgresCount {
		t.Helper()
		counted, err := c.countPostgres(t.Context(), Destination{Name: destination, Source: "app"}, c.table, noProgress)
		if err != nil {
			t.Fatal(err)
		}
		return counted
	}
	first := count("one")
	if count("two") != first || len(c.postgres.counts) != 1 {
		t.Errorf("two destinations counted Postgres %d times", len(c.postgres.counts))
	}
	// A destination's next check counts anew, and so does one after long.
	again := count("one")
	if again == first || count("two") != again || len(c.postgres.counts) != 2 {
		t.Errorf("their next checks counted Postgres %d times in all, want 2", len(c.postgres.counts))
	}
	again.count.EndedAt = time.Now().Add(-shareFor - time.Minute)
	if count("three") == again {
		t.Error("an old count is shared")
	}
}

func TestCutRanges(t *testing.T) {
	pieces := func(rows ...int64) rowcount.Count {
		var count rowcount.Count
		for i, n := range rows {
			piece := rowcount.Piece{Rows: n}
			if i < len(rows)-1 {
				piece.Last = rowcount.Key{strconv.Itoa(i)}
			}
			count.Pieces = append(count.Pieces, piece)
		}
		return count
	}
	for _, c := range []struct {
		count  rowcount.Count
		ranges int
	}{
		{pieces(0), 1},
		{pieces(7), 1},
		{pieces(10, 10, 3), 3},
		{pieces(slices.Repeat([]int64{1000}, 5000)...), 99},
		{pieces(append(slices.Repeat([]int64{1}, 5000), 100000)...), 5},
	} {
		ranges, rows := cutRanges(c.count)
		if len(ranges) != c.ranges || len(rows) != len(ranges) || sum(rows) != c.count.Rows() {
			t.Errorf("%d pieces make %d ranges of %d rows, want %d of %d", len(c.count.Pieces), len(ranges), sum(rows), c.ranges, c.count.Rows())
		}
		for i, of := range ranges {
			if (of.After == "") != (i == 0) || (of.To == "") != (i == len(ranges)-1) || i > 0 && of.After != ranges[i-1].To {
				t.Errorf("range %d of %d is %v", i, len(ranges), of)
			}
		}
	}
}

// Changes wait only while the table is copied.
func TestTheTableIsHeldOnlyForItsCopy(t *testing.T) {
	c := newChecking(t, 95)
	c.account.lost[12] = true
	held, copied := false, false
	c.hold = func(Destination, string) func() {
		held = true
		return func() { held = false }
	}
	c.account.copying = func() { copied = held }
	c.account.counted = func(n int) {
		if held {
			t.Errorf("count %d holds the table", n)
		}
	}
	c.once(t, c.start(t))
	if !copied || held {
		t.Errorf("the table was held for its copy: %v, and after the check: %v", copied, held)
	}
}

// The console would say that it cannot tell where the counts differ.
func TestASmallTablesDifferenceIsInItsOneRange(t *testing.T) {
	c := newChecking(t, 95)
	c.postgres.size = 1000
	c.account.lost[12] = true
	first := c.start(t)
	result := c.once(t, first)
	wantCounts(t, result, 95, 94, rangeDifference{keyRange{}, 95, 94})
	second, err := first.again(t.Context(), result, noProgress)
	if err != nil {
		t.Fatal(err)
	}
	wantCounts(t, c.once(t, second), 95, 94, rangeDifference{keyRange{}, 95, 94})
}
