package sink

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	sf "github.com/snowflakedb/gosnowflake"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// reports are the progress an engine reported, by table, and apart from it
// the table's resync, as its rows say.
type reports struct {
	mu     sync.Mutex
	last   Progress
	merged int64
	states []string
	resync *v1alpha1.TableResync
	// check is the table's row check.
	check v1alpha1.TableRowCheck
}

func (r *reports) Report(_ context.Context, _ string, progress ...Progress) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range progress {
		if p.RowCheck != nil {
			r.check = *p.RowCheck
			continue
		}
		if p.resyncOnly {
			r.resync = p.Resync
			continue
		}
		r.last = p
		r.merged += p.Merged
		if len(r.states) == 0 || r.states[len(r.states)-1] != p.State {
			r.states = append(r.states, p.State)
		}
	}
	return nil
}

func (r *reports) rowCheck() v1alpha1.TableRowCheck {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.check
}

func (r *reports) latest() Progress {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.last
}

// notesTable is the destination's one table, the simulated source's.
var notesTable = cdc.Table{Schema: "public", Name: "notes"}

func notesDestination(account snowflake.Account) Destination {
	return Destination{
		Name: "notes", Source: "app", Names: testNames, Account: account,
		Tables: []DestinationTable{{Table: notesTable, Warehouse: "NOTES"}},
	}
}

// newEngine is an engine of the source's cluster, of small batches, so that
// a few changes make several.
func newEngine(s *source, r Reporter) *Engine {
	return &Engine{Kafka: s.kafka(), Decoder: &Decoder{Schemas: s.registry()}, Reporter: r, BatchChanges: 3, Backoff: time.Millisecond}
}

// landed is the warehouse table, as source.want writes it.
func landed(t *testing.T, db *sql.DB) string {
	t.Helper()
	return query(t, db, "SELECT ID, IFF("+columnDeleted+", 'deleted', NOTE) FROM NOTES ORDER BY ID")
}

func catchUp(t *testing.T, e *Engine, db *sql.DB, d Destination) {
	t.Helper()
	if err := e.CatchUp(t.Context(), db, d); err != nil {
		t.Fatal(err)
	}
}

// committed is the destination's consumer group's offset of the topic.
func committed(t *testing.T, s *source) int64 {
	t.Helper()
	offsets, err := kadm.NewClient(s.producer).FetchOffsets(t.Context(), Group("notes"))
	if err != nil {
		t.Fatal(err)
	}
	offset, _ := offsets.Lookup(notesTopic, 0)
	return offset.At
}

// end is the end of what the source committed.
func end(t *testing.T, s *source) int64 {
	t.Helper()
	ends, err := kadm.NewClient(s.producer).ListCommittedOffsets(s.context(), notesTopic)
	if err != nil {
		t.Fatal(err)
	}
	offset, _ := ends.Lookup(notesTopic, 0)
	return offset.Offset
}

func TestTheEngineLandsTheSourcesRows(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	r := &reports{}
	e, d := newEngine(s, r), notesDestination(account)
	e.Metrics = NewMetrics(prometheus.NewRegistry())

	// No change yet: the table waits.
	catchUp(t, e, db, d)
	if last := r.latest(); last.State != v1alpha1.TablePending || last.Message != "Waiting for the table's first change." {
		t.Errorf("before any change: %+v", last)
	}

	s.poll(read(1, "a"), read(2, "b"), read(3, "c"), read(4, "d"), read(5, "e"))
	s.poll(update(1, "a2"), insert(6, "f"), remove(2))
	s.abort(insert(7, "never"), update(1, "never"))
	s.poll(update(3, "c2"), update(3, "c3"), insert(9, "i"), remove(9))
	catchUp(t, e, db, d)
	if got, want := landed(t, db), s.want(); got != want {
		t.Fatalf("landed\n%s\nwant\n%s", got, want)
	}
	if last := r.latest(); last.State != v1alpha1.TableMerging || last.Message != "" {
		t.Errorf("after merging: %+v", last)
	}
	if want := []string{v1alpha1.TablePending, v1alpha1.TableCreating, v1alpha1.TableMerging}; strings.Join(r.states, " ") != strings.Join(want, " ") {
		t.Errorf("states %v, want %v", r.states, want)
	}
	if next := end(t, s); committed(t, s) != next {
		t.Errorf("the group's offset %d is not the topic's end %d", committed(t, s), next)
	}

	// A truncate marks every row deleted; the rows after it land, as do
	// the truncate and the rows again, delivered twice.
	s.poll(truncate(), insert(8, "h"), insert(1, "a3"))
	s.deliverAgain(3)
	s.poll(update(8, "h2"))
	catchUp(t, e, db, d)
	if got, want := landed(t, db), s.want(); got != want {
		t.Fatalf("after the truncate, landed\n%s\nwant\n%s", got, want)
	}
	// Nothing new, nothing merged.
	merged := r.merged
	catchUp(t, e, db, d)
	if r.merged != merged {
		t.Errorf("a catch-up without changes merged %d rows", r.merged-merged)
	}

	// The metrics follow the table.
	table := notesTable.String()
	if got := testutil.ToFloat64(e.Metrics.merged.WithLabelValues("notes", table)); got != float64(r.merged) || got == 0 {
		t.Errorf("rows merged %v, the status has %d", got, r.merged)
	}
	if got := testutil.ToFloat64(e.Metrics.latestChange.WithLabelValues("notes", table)); got != float64(s.at.Unix()) {
		t.Errorf("the latest change committed at %v, want %d", got, s.at.Unix())
	}
	if got := testutil.ToFloat64(e.Metrics.caughtUp.WithLabelValues("notes", table)); time.Since(time.Unix(int64(got), 0)) > time.Minute {
		t.Errorf("caught up at %v", got)
	}
	if got := testutil.ToFloat64(e.Metrics.stopped.WithLabelValues("notes", table)); got != 0 {
		t.Errorf("stopped %v", got)
	}
	// Each batch merged counts, with its messages' bytes and how long it
	// took; the truncate, which merges no batch, does not.
	batches := testutil.ToFloat64(e.Metrics.batches.WithLabelValues("notes", table))
	if batches == 0 || testutil.ToFloat64(e.Metrics.bytes.WithLabelValues("notes", table)) < 10*batches {
		t.Errorf("%v batches of %v bytes", batches, testutil.ToFloat64(e.Metrics.bytes.WithLabelValues("notes", table)))
	}
	if n := testutil.CollectAndCount(e.Metrics.batchDuration); n != 1 {
		t.Errorf("%d batch durations, want the table's", n)
	}
}

func TestATableResumesFromSnowflakesPositionNotKafkas(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	e, d := newEngine(s, &reports{}), notesDestination(account)
	s.poll(insert(1, "a"))
	catchUp(t, e, db, d)

	// The group's offset, a copy, is past changes the table has not merged.
	var offsets kadm.Offsets
	offsets.Add(kadm.Offset{Topic: notesTopic, Partition: 0, At: 1000, LeaderEpoch: -1})
	if _, err := kadm.NewClient(s.producer).CommitOffsets(t.Context(), Group("notes"), offsets); err != nil {
		t.Fatal(err)
	}
	s.poll(insert(2, "b"))
	catchUp(t, e, db, d)
	if got, want := landed(t, db), s.want(); got != want {
		t.Errorf("landed\n%s\nwant\n%s", got, want)
	}
	if next := end(t, s); committed(t, s) != next {
		t.Errorf("the group's offset %d is not the topic's end %d", committed(t, s), next)
	}
}

// errKilled is a sink killed at a step.
var errKilled = errors.New("killed")

func TestASinkKilledBetweenAnyTwoStepsLandsTheSame(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	d := notesDestination(account)
	s.poll(read(1, "a"), read(2, "b"), read(3, "c"), read(4, "d"))
	s.poll(update(1, "a2"), remove(2), insert(5, "e"))
	s.poll(truncate(), insert(6, "f"), update(6, "f2"), insert(3, "c2"))

	// Each sink is killed one step later than the one before, each
	// resuming where the one before left off, until one is not.
	var steps []string
	for kill := 1; ; kill++ {
		e := newEngine(s, &reports{})
		n := 0
		e.step = func(name string) error {
			n++
			if n == kill {
				steps = append(steps, name)
				return errKilled
			}
			return nil
		}
		catchUp(t, e, db, d)
		if n < kill {
			break
		}
	}
	if got, want := landed(t, db), s.want(); got != want {
		t.Errorf("landed\n%s\nwant\n%s", got, want)
	}
	// Every step was killed after.
	for _, step := range []string{"evolved", "loaded", "merged", "copied", "reported"} {
		if !strings.Contains(strings.Join(steps, " "), step) {
			t.Errorf("no sink was killed after %s: %v", step, steps)
		}
	}
}

func TestTwoSinksAtOnceLandTheSame(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	d := notesDestination(account)
	other := snowflake.Open(account)
	t.Cleanup(func() { _ = other.Close() })
	for round := range 3 {
		base := int64(round * 10)
		s.poll(insert(base+1, "a"), insert(base+2, "b"), update(1, "a"+string(rune('0'+round))), remove(base+2))
		s.poll(insert(base+3, "c"), update(base+3, "c2"))
		if round == 1 {
			s.poll(truncate(), insert(base+4, "d"))
		}
		// Each sink waits for the other to load each batch, so that the two
		// merge it at once.
		loaded := newBarrier(2)
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, sinkDB := range []*sql.DB{db, other} {
			e := newEngine(s, &reports{})
			e.step = func(name string) error {
				if name == "loaded" {
					loaded.wait()
				}
				return nil
			}
			wg.Go(func() { errs[i] = e.CatchUp(t.Context(), sinkDB, d) })
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
		if got, want := landed(t, db), s.want(); got != want {
			t.Fatalf("round %d landed\n%s\nwant\n%s", round, got, want)
		}
	}
}

func TestATableWhoseChangesAreGoneStops(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	d := notesDestination(account)

	t.Run("changes it has not merged", func(t *testing.T) {
		s := newSource(t)
		s.poll(insert(11, "a"))
		catchUp(t, newEngine(s, &reports{}), db, d)
		s.poll(insert(12, "b"))
		s.poll(insert(13, "c"))
		s.dropFirst(4)
		r := &reports{}
		catchUp(t, newEngine(s, r), db, d)
		want := "The table fell behind the source's topic app.public.notes, whose retention dropped its changes from offset 2 to 4: resync the table."
		if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != want {
			t.Errorf("%+v", last)
		}
	})

	t.Run("its topic made again", func(t *testing.T) {
		s := newSource(t)
		s.remake()
		s.poll(insert(1, "a"))
		r := &reports{}
		catchUp(t, newEngine(s, r), db, d)
		if last := r.latest(); last.State != v1alpha1.TableStopped || !strings.HasPrefix(last.Message, "The source's topic app.public.notes was made again") {
			t.Errorf("%+v", last)
		}
	})
}

func TestATableOfChangesItCannotLandStops(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"))
	s.writeRaw([]byte(`{"id": 2}`))
	r := &reports{}
	e := newEngine(s, r)
	e.Metrics = NewMetrics(prometheus.NewRegistry())
	catchUp(t, e, db, notesDestination(account))
	// A Postgres source's table resyncs; only a custom source's topics skip
	// messages.
	if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != "Not Avro in Confluent's wire format." || last.StoppedAt != nil {
		t.Errorf("%+v", last)
	}
	if got := testutil.ToFloat64(e.Metrics.failures.WithLabelValues("notes", notesTable.String(), kindChange)); got != 1 {
		t.Errorf("%v failures of a change, want 1", got)
	}
	if got := landed(t, db); got != "1 a" {
		t.Errorf("landed %s, want the change before", got)
	}
}

func TestAFaultOfTheCustomersStopsTheTableUntilFixed(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"))
	r := &reports{}
	e := newEngine(s, r)
	e.Metrics = NewMetrics(prometheus.NewRegistry())

	broken := account
	broken.Warehouse = "CHANGEPORT_NO_SUCH_WAREHOUSE"
	brokenDB := snowflake.Open(broken)
	t.Cleanup(func() { _ = brokenDB.Close() })
	catchUp(t, e, brokenDB, notesDestination(broken))
	if last := r.latest(); last.State != v1alpha1.TableStopped || !strings.HasPrefix(last.Message, "The destination's role may no longer use its warehouse") {
		t.Errorf("without its warehouse: %+v", last)
	}
	if got := testutil.ToFloat64(e.Metrics.failures.WithLabelValues("notes", notesTable.String(), snowflake.KindPrivileges)); got != 1 {
		t.Errorf("%v failures of privileges, want 1", got)
	}

	catchUp(t, e, db, notesDestination(account))
	if last := r.latest(); last.State != v1alpha1.TableMerging || last.Message != "" {
		t.Errorf("once fixed: %+v", last)
	}
	if got := landed(t, db); got != "1 a" {
		t.Errorf("landed %s", got)
	}
}

func TestClassify(t *testing.T) {
	for _, c := range []struct {
		err   error
		fault snowflake.Fault
	}{
		{&sf.SnowflakeError{Number: 390144, Message: "JWT token is invalid."}, snowflake.Customer},
		{&sf.SnowflakeError{Number: 3001, Message: "Insufficient privileges to operate on table 'NOTES'"}, snowflake.Customer},
		{&sf.SnowflakeError{Number: 606, Message: "No active warehouse selected in the current session."}, snowflake.Customer},
		{&sf.SnowflakeError{Number: 606, Message: "Warehouse 'WH' cannot be resumed because resource monitor 'RM' has exceeded its quota."}, snowflake.Customer},
		{&sf.SnowflakeError{Number: 100038, SQLState: "22018", Message: "Numeric value 'x' is not recognized"}, snowflake.TableFault},
		{&sf.SnowflakeError{Number: 904, SQLState: "42000", Message: "invalid identifier 'NEW_COLUMN'"}, snowflake.TableFault},
		{&sf.SnowflakeError{Number: 625, SQLState: "57014", Message: "Statement reached its statement or warehouse timeout"}, snowflake.Transient},
		{errors.New("dial tcp: connection refused"), snowflake.Transient},
	} {
		if fault, reason := snowflake.Classify(c.err); fault != c.fault || reason == "" {
			t.Errorf("%v: %v, %q, want %v", c.err, fault, reason, c.fault)
		}
	}
	_, reason := snowflake.Classify(&sf.SnowflakeError{Number: 606, Message: "Warehouse 'WH' cannot be resumed because resource monitor 'RM' has exceeded its quota."})
	if !strings.HasPrefix(reason, "A resource monitor suspended the warehouse") {
		t.Errorf("a resource monitor's suspension: %s", reason)
	}
}

func TestDebeziumsChangesLandThroughTheEngine(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	c := loadCaptured(t)
	topic := cdc.TopicName("types_7031", cdc.Table{Schema: "public", Name: "spike_types"})
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.TransactionalID("connect-types"), kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	// The snapshot's rows in one transaction and each change after in one
	// of its own.
	transactions := [][]int{{0, 1, 2, 3, 4}, {5}, {6, 7}, {8}}
	for _, messages := range transactions {
		if err := producer.BeginTransaction(); err != nil {
			t.Fatal(err)
		}
		for _, i := range messages {
			m := c.messages[i]
			if err := producer.ProduceSync(t.Context(), &kgo.Record{Key: decodeBase64(t, m.Key), Value: decodeBase64(t, m.Value)}).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
		if err := producer.EndTransaction(t.Context(), kgo.TryCommit); err != nil {
			t.Fatal(err)
		}
	}

	r := &reports{}
	e := &Engine{Kafka: []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}, Decoder: &Decoder{Schemas: c.registry}, Reporter: r}
	d := Destination{
		Name: "types", Source: "types_7031", Names: testNames, Account: account,
		Tables: []DestinationTable{{Table: cdc.Table{Schema: "public", Name: "spike_types"}, Warehouse: "SPIKE_TYPES"}},
	}
	catchUp(t, e, db, d)
	// Row 5's year is outside Snowflake's: the rows before it land, and the
	// table stops at it.
	want := "The change at offset 3: column TS3: the year -4712 is outside Snowflake's, 1 to 9999."
	if last := r.latest(); last.State != v1alpha1.TableStopped || last.Message != want {
		t.Errorf("%+v", last)
	}
	if got := query(t, db, "SELECT ID FROM SPIKE_TYPES ORDER BY ID"); got != "1\n2\n4" {
		t.Errorf("landed %q, want the rows before row 5", got)
	}
	if got := query(t, db, "SELECT NEXT_OFFSET FROM "+offsetsOf("SPIKE_TYPES")+" WHERE TABLE_NAME = 'SPIKE_TYPES'"); got != "3" {
		t.Errorf("the position is %s, want row 5's", got)
	}
}

// barrier lets n goroutines wait for each other, again and again; one that
// waits half a minute goes on without the others.
type barrier struct {
	mu      sync.Mutex
	n       int
	waiting int
	release chan struct{}
}

func newBarrier(n int) *barrier { return &barrier{n: n, release: make(chan struct{})} }

func (b *barrier) wait() {
	b.mu.Lock()
	release := b.release
	b.waiting++
	if b.waiting == b.n {
		b.waiting, b.release = 0, make(chan struct{})
		close(release)
		b.mu.Unlock()
		return
	}
	b.mu.Unlock()
	select {
	case <-release:
	case <-time.After(30 * time.Second):
	}
}

func TestTruncatesBeforeAnyRowLand(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	e, d := newEngine(s, &reports{}), notesDestination(account)
	// Truncates of a table with no rows yet, in two catch-ups, before its
	// warehouse table exists.
	s.poll(truncate())
	catchUp(t, e, db, d)
	s.poll(truncate())
	catchUp(t, e, db, d)
	s.poll(insert(1, "a"), truncate(), insert(2, "b"))
	catchUp(t, e, db, d)
	if got, want := landed(t, db), s.want(); got != want {
		t.Errorf("landed\n%s\nwant\n%s", got, want)
	}
}

func TestATableWhoseTopicEndsInMarkersKeepsUp(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	r := &reports{}
	e, d := newEngine(s, r), notesDestination(account)
	s.poll(insert(1, "a"))
	catchUp(t, e, db, d)
	// An aborted transaction leaves only its changes and its marker,
	// which retention then drops: nothing the table needs is gone.
	s.abort(insert(2, "never"))
	catchUp(t, e, db, d)
	next := end(t, s)
	session := openSession(t, db, "NOTES")
	if position, _, _ := session.Position(t.Context(), "NOTES"); position.only().Next != next {
		t.Errorf("the position is %d, want the topic's end %d", position.only().Next, next)
	}
	s.dropFirst(next)
	catchUp(t, e, db, d)
	if last := r.latest(); last.State != v1alpha1.TableMerging || last.Message != "" {
		t.Errorf("%+v", last)
	}
}

// A table's position is copied to Kafka for its lag, which would be off
// until the next catch-up, up to a day, without another try.
func TestCommitPositionTriesAgain(t *testing.T) {
	refused := errors.New("not the coordinator")
	commits := func(failures int) (func(context.Context) error, *int) {
		calls := 0
		return func(context.Context) error {
			calls++
			if calls <= failures {
				return refused
			}
			return nil
		}, &calls
	}
	commit, calls := commits(2)
	if err := commitPosition(t.Context(), commit, time.Millisecond); err != nil || *calls != 3 {
		t.Errorf("a commit refused twice: %v after %d tries, want none after 3", err, *calls)
	}
	commit, calls = commits(10)
	if err := commitPosition(t.Context(), commit, time.Millisecond); !errors.Is(err, refused) || *calls != 3 {
		t.Errorf("a commit always refused: %v after %d tries, want its error after 3", err, *calls)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	commit, calls = commits(10)
	if err := commitPosition(ctx, commit, time.Hour); err == nil || *calls != 1 {
		t.Errorf("a commit refused as the sink stops: %v after %d tries, want an error after 1", err, *calls)
	}
}
