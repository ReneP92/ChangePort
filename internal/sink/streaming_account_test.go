package sink

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// streamingRun is an engine running a destination until stop.
type streamingRun struct {
	mu          sync.Mutex
	destination Destination
	wake        chan struct{}
	stop        func()
}

func streamingDestination(account snowflake.Account) Destination {
	d := notesDestination(account)
	d.Streaming = true
	return d
}

func runEngine(t *testing.T, e *Engine, d Destination) *streamingRun {
	t.Helper()
	return runEngineEvery(t, e, d, 2*time.Second)
}

func runEngineEvery(t *testing.T, e *Engine, d Destination, interval time.Duration) *streamingRun {
	t.Helper()
	// The other tests' transactions are the shared test user's too.
	e.keepOthers = true
	run := &streamingRun{destination: d, wake: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.Run(ctx, func() (Destination, time.Duration) {
			run.mu.Lock()
			defer run.mu.Unlock()
			return run.destination, interval
		}, run.wake)
	}()
	run.stop = func() {
		cancel()
		<-done
	}
	t.Cleanup(run.stop)
	return run
}

// change changes the destination and wakes its engine, as the supervisor
// does.
func (r *streamingRun) change(change func(d *Destination)) {
	r.mu.Lock()
	r.destination.Tables = slices.Clone(r.destination.Tables)
	change(&r.destination)
	r.mu.Unlock()
	r.wake <- struct{}{}
}

// copiesTable is a second table of the simulated source, which holds what
// its first does.
var copiesTable = cdc.Table{Schema: "public", Name: "copies"}

func TestAStreamLandsTheSourcesRows(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	copies, err := kgo.NewClient(append(s.kafka(), kgo.DefaultProduceTopic("app.public.copies"))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(copies.Close)
	if _, err := kadm.NewClient(copies).CreateTopic(t.Context(), 1, 1, nil, "app.public.copies"); err != nil {
		t.Fatal(err)
	}
	r := &reports{}
	e := newEngine(s, r)
	e.BatchChanges = 0
	d := streamingDestination(account)
	d.Tables = append(d.Tables, DestinationTable{Table: copiesTable, Warehouse: "COPIES"})
	runEngine(t, e, d)

	for i, until := int64(0), time.Now().Add(time.Minute); time.Now().Before(until); i++ {
		sent := len(s.sent)
		switch id := i%20 + 1; {
		case i%50 == 49:
			s.poll(truncate(), insert(id, strconv.FormatInt(i, 10)))
		case s.rows[id] == nil:
			s.poll(insert(id, strconv.FormatInt(i, 10)))
		case i%7 == 0:
			s.poll(remove(id))
		default:
			s.poll(update(id, strconv.FormatInt(i, 10)))
		}
		for _, sent := range s.sent[sent:] {
			if err := copies.ProduceSync(t.Context(), &kgo.Record{Key: sent.Key, Value: sent.Value}).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	want := s.want()
	eventually(t, "every change of both tables", func() bool {
		return landed(t, db) == want && query(t, db, "SELECT ID, IFF("+columnDeleted+", 'deleted', NOTE) FROM COPIES ORDER BY ID") == want
	})
	eventually(t, "the group's offset at the topic's end", func() bool { return committed(t, s) == end(t, s) })
}

func TestAStreamKilledBetweenAnyTwoStepsLandsTheSame(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(read(1, "a"), read(2, "b"), read(3, "c"), read(4, "d"))
	s.poll(update(1, "a2"), remove(2), insert(5, "e"))
	s.poll(truncate(), insert(6, "f"), update(6, "f2"), insert(3, "c2"))

	var steps []string
	for kill, killed := 1, true; killed; kill++ {
		e := newEngine(s, &reports{})
		e.Metrics = NewMetrics(prometheus.NewRegistry())
		// Only the table's one start runs its steps.
		n, dead := 0, make(chan struct{})
		e.step = func(name string) error {
			n++
			if n == kill {
				steps = append(steps, name)
				close(dead)
			}
			if n >= kill {
				return errKilled
			}
			return nil
		}
		run := runEngine(t, e, streamingDestination(account))
		killed = false
		eventually(t, "end of the catch-up", func() bool {
			select {
			case <-dead:
				killed = true
			default:
			}
			return killed || testutil.ToFloat64(e.Metrics.caughtUp.WithLabelValues("notes", notesTable.String())) > 0
		})
		run.stop()
	}
	if got, want := landed(t, db), s.want(); got != want {
		t.Errorf("landed\n%s\nwant\n%s", got, want)
	}
	for _, step := range []string{"evolved", "loaded", "merged", "copied", "reported"} {
		if !slices.Contains(steps, step) {
			t.Errorf("no sink was killed after %s: %v", step, steps)
		}
	}
}

func TestAQuietStreamAsksSnowflakeNothing(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"))
	runEngine(t, newEngine(s, &reports{}), streamingDestination(account))
	eventually(t, "the first change", func() bool { return hasNotes(t, db) && landed(t, db) == "1 a" })

	// What the start asks after its merge is over by then.
	time.Sleep(5 * time.Second)
	from := query(t, db, "SELECT TO_CHAR(DATE_PART(EPOCH_SECOND, CURRENT_TIMESTAMP()) + 1)")
	time.Sleep(30 * time.Second)
	asked := query(t, db, `SELECT QUERY_TEXT FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(END_TIME_RANGE_START => TO_TIMESTAMP_LTZ('`+from+`'), RESULT_LIMIT => 10000))
  WHERE SCHEMA_NAME = CURRENT_SCHEMA() AND START_TIME >= TO_TIMESTAMP_LTZ('`+from+`') AND NOT CONTAINS(QUERY_TEXT, 'QUERY_HISTORY')`)
	if asked != "" {
		t.Errorf("with nothing new, the sink asked Snowflake\n%s", asked)
	}
	s.poll(update(1, "a2"))
	eventually(t, "the next change", func() bool { return landed(t, db) == "1 a2" })
}

// hasNotes reports whether the warehouse table NOTES exists.
func hasNotes(t *testing.T, db *sql.DB) bool {
	t.Helper()
	return query(t, db, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = 'NOTES'") == "1"
}

func TestSwitchingModesLandsTheSame(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	r := &reports{}
	run := runEngine(t, newEngine(s, r), notesDestination(account))
	id := int64(0)
	arrive := func() {
		for range 5 {
			id++
			s.poll(insert(id, "new"), update(max(1, id-1), fmt.Sprint("changed ", id)))
			time.Sleep(200 * time.Millisecond)
		}
	}
	arrive()
	for i, streaming := range []bool{true, false, true} {
		run.change(func(d *Destination) { d.Streaming = streaming })
		arrive()
		want := s.want()
		eventually(t, fmt.Sprintf("every change after switch %d", i+1), func() bool { return hasNotes(t, db) && landed(t, db) == want })
		days := map[bool]string{true: "YES 0", false: "YES 1"}[streaming]
		if got := kept(t, db, "NOTES"); got != days {
			t.Errorf("after switch %d the table is transient and keeps %q, want %q", i+1, got, days)
		}
	}
	run.stop()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.merged < id {
		t.Errorf("%d rows reported merged, want at least the %d inserted", r.merged, id)
	}
}

func TestATopicMadeAgainStopsAStreamingTable(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"))
	r := &reports{}
	runEngine(t, newEngine(s, r), streamingDestination(account))
	eventually(t, "the first change", func() bool { return hasNotes(t, db) && landed(t, db) == "1 a" })
	time.Sleep(3 * time.Second)

	s.remake()
	time.Sleep(3 * time.Second)
	s.poll(insert(2, "b"))
	eventually(t, "the table's stop", func() bool { return r.latest().State == v1alpha1.TableStopped })
	if last := r.latest(); !strings.HasPrefix(last.Message, "The source's topic app.public.notes was made again") {
		t.Errorf("%+v", last)
	}
	if got := landed(t, db); got != "1 a" {
		t.Errorf("landed %s, want what the old topic held", got)
	}
}

func TestAResyncFinishesWhileStreaming(t *testing.T) {
	t.Parallel()
	db, account := testAccount(t)
	s := newSource(t)
	s.poll(insert(1, "a"), insert(2, "b"), insert(3, "c"))
	r := &reports{}
	run := runEngine(t, newEngine(s, r), streamingDestination(account))
	eventually(t, "the first changes", func() bool { return hasNotes(t, db) && landed(t, db) == "1 a\n2 b\n3 c" })
	exec(t, db, "DELETE FROM NOTES WHERE ID = 1")

	run.change(func(d *Destination) { d.Requests = map[cdc.Table]string{notesTable: "2026-12-02T10:00:00Z"} })
	eventually(t, "the resync's start", func() bool {
		resync := r.latestResync()
		return resync != nil && resync.State == v1alpha1.ResyncCopying
	})
	key := "notes/" + r.latestResync().Attempt
	s.poll(s.scanRows()...)
	time.Sleep(5 * time.Second)
	run.change(func(d *Destination) {
		d.Tables[0].Scan = Scan{State: v1alpha1.SnapshotDone, Resyncs: []string{key}}
	})
	eventually(t, "the resync's end", func() bool { return r.latestResync().State == v1alpha1.ResyncDone })
	if got, want := landed(t, db), "1 a\n2 b\n3 c"; got != want {
		t.Errorf("the resynced table holds\n%s\nwant\n%s", got, want)
	}
	if got := copies(t, db); got != "0" {
		t.Errorf("%s copies left", got)
	}
	if got := kept(t, db, "NOTES"); got != "YES 0" {
		t.Errorf("the resynced table is transient and keeps %q, want YES 0", got)
	}
}
