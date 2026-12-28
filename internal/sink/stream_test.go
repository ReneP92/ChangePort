package sink

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ReneP92/changeport/internal/cdc"
)

// streamTest runs a stream against topics and starts of its own, in a
// synctest bubble, whose time passes only while everything waits.
type streamTest struct {
	*testing.T
	wake chan struct{}

	mu          sync.Mutex
	destination Destination
	topics      map[cdc.Table]int64
	kafka       error
	started     map[string]int
	refusals    []error
	upToDate    map[string]int
	// start is what a start does; it catches up with the topic by default.
	start func(ctx context.Context, table string) outcome
}

// testStream runs a stream of tables, whose topics hold nothing yet, during the
// test's body.
func testStream(t *testing.T, tables []string, body func(s *streamTest)) {
	synctest.Test(t, func(t *testing.T) {
		s := &streamTest{
			T: t, wake: make(chan struct{}, 1), destination: Destination{Name: "notes", Streaming: true},
			topics: map[cdc.Table]int64{}, started: map[string]int{}, upToDate: map[string]int{},
		}
		for _, name := range tables {
			s.destination.Tables = append(s.destination.Tables, DestinationTable{Table: tableNamed(name), Warehouse: name})
			s.topics[tableNamed(name)] = 0
		}
		stream := stream{
			every:  time.Second,
			latest: s.latest,
			wake:   s.wake,
			ends: func(context.Context, Destination) (map[cdc.Table][]int64, error) {
				s.mu.Lock()
				defer s.mu.Unlock()
				ends := map[cdc.Table][]int64{}
				for table, end := range s.topics {
					ends[table] = []int64{end}
				}
				return ends, s.kafka
			},
			start: func(ctx context.Context, _ Destination, table DestinationTable) outcome {
				s.mu.Lock()
				s.started[table.Table.Name]++
				start := s.start
				s.mu.Unlock()
				if start != nil {
					return start(ctx, table.Table.Name)
				}
				return s.toEnd(table.Table.Name)
			},
			upToDate: func(_ Destination, tables []cdc.Table) {
				s.mu.Lock()
				defer s.mu.Unlock()
				for _, table := range tables {
					s.upToDate[table.Name]++
				}
			},
			refused: func(_ context.Context, _ Destination, err error) {
				s.mu.Lock()
				defer s.mu.Unlock()
				s.refusals = append(s.refusals, err)
			},
			logger: (&Engine{}).logger(),
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			stream.run(ctx)
		}()
		body(s)
		cancel()
		<-done
	})
}

func (s *streamTest) latest() (Destination, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.destination, s.destination.Streaming
}

// change changes the destination, and wakes the stream, as the supervisor
// does.
func (s *streamTest) change(change func(d *Destination)) {
	s.mu.Lock()
	s.destination.Tables = slices.Clone(s.destination.Tables)
	change(&s.destination)
	s.mu.Unlock()
	s.wake <- struct{}{}
}

func (s *streamTest) write(table string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topics[tableNamed(table)]++
}

func (s *streamTest) toEnd(table string) outcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	return toEnd(s.topics[tableNamed(table)])
}

func (s *streamTest) startWith(start func(ctx context.Context, table string) outcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.start = start
}

func (s *streamTest) answerWith(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kafka = err
}

func (s *streamTest) foundUpToDate(table string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.upToDate[table]
}

func (s *streamTest) told() []error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.refusals)
}

// after lets time pass, and compares how often each table has started.
func (s *streamTest) after(wait time.Duration, want map[string]int) {
	s.Helper()
	time.Sleep(wait)
	synctest.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !maps.Equal(s.started, want) {
		s.Fatalf("after %s more the tables started %v times, want %v", wait, s.started, want)
	}
}

func TestAStreamStartsOnlyTablesWithSomethingNew(t *testing.T) {
	testStream(t, []string{"orders", "customers"}, func(s *streamTest) {
		s.after(time.Hour, map[string]int{"orders": 1, "customers": 1})
		s.write("orders")
		s.after(1100*time.Millisecond, map[string]int{"orders": 2, "customers": 1})
		s.write("orders")
		s.after(13*time.Second, map[string]int{"orders": 2, "customers": 1})
		s.after(2*time.Second, map[string]int{"orders": 3, "customers": 1})
		// Told each second that nothing waits, without a start.
		if n := s.foundUpToDate("customers"); n < 3600 {
			t.Errorf("customers was found up to date %d times in an hour", n)
		}
	})
}

func TestASlowTableDoesNotHoldUpOthers(t *testing.T) {
	testStream(t, []string{"orders", "customers"}, func(s *streamTest) {
		s.startWith(func(ctx context.Context, table string) outcome {
			if table == "orders" {
				select {
				case <-ctx.Done():
				case <-time.After(10 * time.Minute):
				}
			}
			return s.toEnd(table)
		})
		s.after(time.Minute, map[string]int{"orders": 1, "customers": 1})
		for n := range 3 {
			s.write("customers")
			s.after(20*time.Second, map[string]int{"orders": 1, "customers": n + 2})
		}
	})
}

func TestAStreamFinishesWhatIsUnderWayBeforeBatch(t *testing.T) {
	testStream(t, []string{"orders"}, func(s *streamTest) {
		finished := false
		s.startWith(func(ctx context.Context, table string) outcome {
			time.Sleep(time.Minute)
			finished = ctx.Err() == nil
			return s.toEnd(table)
		})
		s.after(time.Second, map[string]int{"orders": 1})
		s.change(func(d *Destination) { d.Streaming = false })
		s.write("orders")
		s.after(2*time.Minute, map[string]int{"orders": 1})
		if !finished {
			t.Error("the start under way was cut off")
		}
	})
}

func TestAnAdminsChangeTriesStoppedTablesAtOnce(t *testing.T) {
	testStream(t, []string{"orders", "customers"}, func(s *streamTest) {
		s.startWith(func(_ context.Context, table string) outcome {
			if table == "orders" {
				return outcome{kind: stopped}
			}
			return s.toEnd(table)
		})
		s.after(time.Minute, map[string]int{"orders": 1, "customers": 1})
		s.change(func(d *Destination) { d.Attention = "2" })
		s.after(time.Second, map[string]int{"orders": 2, "customers": 1})
		s.change(func(d *Destination) { d.Requests = map[cdc.Table]string{tableNamed("customers"): "resync"} })
		s.after(time.Second, map[string]int{"orders": 2, "customers": 2})
		// Woken for nothing of the tables', none starts.
		s.change(func(*Destination) {})
		s.after(time.Second, map[string]int{"orders": 2, "customers": 2})
	})
}

func TestAnUnansweringKafkaStartsNothing(t *testing.T) {
	testStream(t, []string{"orders"}, func(s *streamTest) {
		s.after(time.Minute, map[string]int{"orders": 1})
		s.answerWith(errors.New("no broker answers"))
		known := s.foundUpToDate("orders")
		s.write("orders")
		s.after(time.Minute, map[string]int{"orders": 1})
		if s.foundUpToDate("orders") != known {
			t.Error("the table was found up to date without Kafka's answer")
		}
		s.answerWith(nil)
		s.after(2*time.Second, map[string]int{"orders": 2})
	})
}

func TestARefusedSignInStopsEveryTableAndIsTriedOnce(t *testing.T) {
	var tables []string
	for i := range 200 {
		tables = append(tables, fmt.Sprintf("t%03d", i))
	}
	total := func(s *streamTest) (n int) {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, started := range s.started {
			n += started
		}
		return n
	}
	testStream(t, tables, func(s *streamTest) {
		refused := errors.New("the key signs in no longer")
		s.startWith(func(context.Context, string) outcome {
			time.Sleep(100 * time.Millisecond)
			return outcome{kind: signInRefused, err: refused}
		})
		time.Sleep(4 * time.Minute)
		if got := total(s); got != streamingAtOnce {
			t.Errorf("%d sign-ins at first, want %d", got, streamingAtOnce)
		}
		if told := s.told(); len(told) != 1 || !errors.Is(told[0], refused) {
			t.Errorf("the refusals told of are %v, want one", told)
		}
		time.Sleep(2 * time.Minute)
		if got := total(s); got != streamingAtOnce+1 {
			t.Errorf("%d sign-ins after 6 minutes, want one more", got-streamingAtOnce)
		}
		s.startWith(nil)
		time.Sleep(6 * time.Minute)
		if got := total(s); got < 200 {
			t.Errorf("%d starts once the key signs in, want every table's", got)
		}
	})
}
