package sink

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sf "github.com/snowflakedb/gosnowflake"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

func TestStreamingTablesShareTheirMemory(t *testing.T) {
	e := &Engine{StreamingBytes: 128 << 20}
	var starts []*memory
	for range 10 {
		m, err := e.takeMemory(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if got := m.batchBytes(DefaultBatchBytes); got != streamingBatch {
			t.Fatalf("a start's batches hold %d bytes, want %d", got, streamingBatch)
		}
		starts = append(starts, m)
	}
	held := func() (total int64) {
		for _, m := range starts {
			total += m.held
		}
		return total
	}
	for _, m := range starts {
		m.grow()
	}
	if held() != 10*streamingBatch {
		t.Errorf("ten starts hold %d bytes, want %d: no more is free", held(), 10*streamingBatch)
	}
	starts[0].release()
	starts = starts[1:]
	for _, m := range starts {
		m.grow()
	}
	grown := slices.DeleteFunc(slices.Clone(starts), func(m *memory) bool { return m.batchBytes(DefaultBatchBytes) != DefaultBatchBytes })
	if len(grown) != 1 || held() != 128<<20 {
		t.Errorf("%d starts have a large batch and all hold %d bytes, want one and %d", len(grown), held(), 128<<20)
	}
	soon, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := e.takeMemory(soon); err == nil {
		t.Error("a start began with no memory free")
	}
	grown[0].release()
	if _, err := e.takeMemory(t.Context()); err != nil {
		t.Error(err)
	}
}

func TestTablesFarBehindLeaveOthersMemory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const merge = 20 * time.Second
		e := &Engine{StreamingBytes: 128 << 20}
		ctx, stop := context.WithCancel(t.Context())
		var backlogs sync.WaitGroup
		defer backlogs.Wait()
		defer stop()
		var large atomic.Int32
		for range 2 {
			backlogs.Go(func() {
				m, err := e.takeMemory(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				defer m.release()
				for m.next(ctx, true) == nil && ctx.Err() == nil {
					if m.batchBytes(DefaultBatchBytes) == DefaultBatchBytes {
						large.Add(1)
					}
					time.Sleep(merge)
				}
			})
		}
		for range 100 {
			time.Sleep(gatherFor)
			asked := time.Now()
			soon, cancel := context.WithTimeout(ctx, time.Hour)
			m, err := e.takeMemory(soon)
			cancel()
			if waited := time.Since(asked); err != nil || waited > merge {
				t.Fatalf("a table with little to land waited %s for the tables far behind, want at most their batch's %s: %v", waited, merge, err)
			}
			time.Sleep(2 * time.Second)
			m.release()
		}
		stop()
		backlogs.Wait()
		if large.Load() == 0 {
			t.Error("the tables far behind never had a large batch")
		}
		if !e.streamingMemory.TryAcquire(128 << 20) {
			t.Error("memory was kept")
		}
	})
}

func TestADestinationMadeAgainIsMadeReadyAnew(t *testing.T) {
	made := func(id string) Destination {
		names, err := snowflake.NamesFor("warehouse", id)
		if err != nil {
			t.Fatal(err)
		}
		d := notesDestination(snowflake.Account{})
		d.Name, d.Names = "warehouse", names
		return d
	}
	e, before, again := &Engine{}, made("aaaaaa"), made("bbbbbb")
	e.remember(before, "NOTES", nil)
	e.verify(before, "NOTES", &Table{})
	prepared := func(d Destination) bool {
		_, ok := e.preparedTable(d, "NOTES")
		return ok
	}
	if !prepared(before) || e.verifiedColumns(before, "NOTES") == nil {
		t.Error("the engine forgot the table it made ready")
	}
	if prepared(again) || e.verifiedColumns(again, "NOTES") != nil {
		t.Error("a destination made again under the name takes the earlier one's table for its own")
	}
}

func TestListEnds(t *testing.T) {
	s := newSourceOf(t, 2)
	s.poll(insert(2, "a"), insert(4, "b"), insert(1, "c"))
	admin := kadm.NewClient(s.producer)
	ends, err := listEnds(t.Context(), admin, []string{notesTopic, "app.public.none"})
	if err != nil {
		t.Fatal(err)
	}
	// Each partition's changes, and its transaction's marker.
	if len(ends) != 1 || !slices.Equal(ends[notesTopic], []int64{3, 2}) {
		t.Errorf("ends %v, want those of %s alone, 3 and 2", ends, notesTopic)
	}
	if ends, err := listEnds(t.Context(), admin, nil); err != nil || len(ends) > 0 {
		t.Errorf("without topics, ends %v, %v", ends, err)
	}
}

func TestWhatNothingReadsIsNotAskedFor(t *testing.T) {
	s := newSource(t)
	s.poll(insert(1, "a"))
	d := notesDestination(snowflake.Account{})
	d.Tables[0].CopyOnly = true
	ends := func() map[cdc.Table][]int64 {
		t.Helper()
		ends, err := tableEnds(t.Context(), kadm.NewClient(s.producer), d)
		if err != nil {
			t.Fatal(err)
		}
		return ends
	}
	if got := ends(); len(got) > 0 {
		t.Errorf("a refused table's topic is followed: %v", got)
	}
	d.Requests = map[cdc.Table]string{notesTable: "2026-12-02T10:00:00Z"}
	if got := ends(); !slices.Equal(got[notesTable], []int64{2}) {
		t.Errorf("a refused table's resync does not follow its topic: %v", got)
	}
}

func TestAStartThatCannotSignIn(t *testing.T) {
	for _, c := range []struct {
		name  string
		err   error
		want  outcomeKind
		state string
	}{
		{"the key signs in no longer", &sf.SnowflakeError{Number: 390144, Message: "JWT token is invalid."}, signInRefused, ""},
		{"the role is gone", &sf.SnowflakeError{Number: 390186, Message: "Role not granted."}, stopped, v1alpha1.TableStopped},
		{"the network", errors.New("connection reset"), failed, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := &reports{}
			s := starter{engine: &Engine{Reporter: r}, open: func(context.Context) (*Session, error) { return nil, c.err }}
			d := notesDestination(snowflake.Account{})
			ended := s.start(t.Context(), d, d.Tables[0])
			if ended.kind != c.want || r.latest().State != c.state {
				t.Errorf("it ended %+v and said %q, want %v and %q", ended, r.latest().State, c.want, c.state)
			}
			if !s.engine.streamingMemory.TryAcquire(DefaultStreamingBytes) {
				t.Error("the start kept its memory")
			}
		})
	}
}

func TestWithCopy(t *testing.T) {
	table, copied := toEnd(3), toEnd(5)
	copiedOnly := copied
	copiedOnly.copyOnly = true
	stop, fail, refuse := outcome{kind: stopped}, outcome{kind: failed}, outcome{kind: signInRefused}
	for _, c := range []struct {
		name          string
		table, copied outcome
		copyOnly      bool
		want          outcome
	}{
		{"both caught up", table, copied, false, table},
		{"the table waits for its copy", stop, copied, false, copiedOnly},
		{"the copy is tried again", table, fail, false, fail},
		{"the copy waits at a message, not the table", table, stop, false, table},
		{"the copy finds the sign-in refused", table, refuse, false, refuse},
		{"the table found it refused", refuse, fail, false, refuse},
		{"a refused table has only its copy", table, copied, true, copiedOnly},
		{"whose copy stopped", table, stop, true, outcome{kind: stopped, copyOnly: true}},
	} {
		if got := withCopy(c.table, c.copied, c.copyOnly); got.kind != c.want.kind || !slices.Equal(got.next, c.want.next) || got.copyOnly != c.want.copyOnly {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
}

// afterOffsets runs do as the offsets of a topic's end were listed.
type afterOffsets struct {
	lists int
	do    func()
}

func (h *afterOffsets) OnBrokerE2E(_ kgo.BrokerMetadata, key int16, _ kgo.BrokerE2E) {
	if key != int16(kmsg.ListOffsets) {
		return
	}
	if h.lists++; h.lists == 2 {
		h.do()
	}
}

// The new topic's ID with the old one's end would have a table wait for
// changes it takes for read.
func TestATopicMadeAgainWhileItIsListedIsAnError(t *testing.T) {
	s := newSource(t)
	s.poll(insert(1, "a"))
	client, err := kgo.NewClient(append(s.kafka(), kgo.WithHooks(&afterOffsets{do: s.remake}))...)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	states, err := listTopics(t.Context(), client, []string{notesTopic})
	if err != nil {
		t.Fatal(err)
	}
	if state := states[notesTopic]; state.err == nil {
		t.Errorf("the topic is %+v, want an error", state)
	}
}

// Its new topic may be as long as the old one, so that only its ID tells
// that the table has not read it. The Kafka client answers with metadata up
// to 5 seconds old unless it is asked not to.
func TestATopicMadeAgainIsListedAsItIsNow(t *testing.T) {
	s := newSource(t)
	s.poll(insert(1, "a"))
	client, err := kgo.NewClient(s.kafka()...)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	list := func() topicState {
		t.Helper()
		states, err := listTopics(t.Context(), client, []string{notesTopic})
		if err != nil {
			t.Fatal(err)
		}
		return states[notesTopic]
	}
	before := list()
	s.remake()
	s.poll(insert(2, "b"))
	if now := list(); now.id == before.id || !slices.Equal(now.ends(), before.ends()) {
		t.Errorf("made again as long as before, the topic is %+v, and was %+v: want another ID", now, before)
	}
}
