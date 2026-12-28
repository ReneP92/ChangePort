package sink

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	sf "github.com/snowflakedb/gosnowflake"
	"github.com/twmb/franz-go/pkg/kadm"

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
