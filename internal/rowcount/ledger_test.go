package rowcount

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
)

// integers compares keys as numbers, and keeps what it was asked.
type integers struct {
	calls [][]Comparison
	err   error
}

func (c *integers) AtOrBelow(_ context.Context, comparisons []Comparison) ([]bool, error) {
	c.calls = append(c.calls, slices.Clone(comparisons))
	results := make([]bool, len(comparisons))
	for i, comparison := range comparisons {
		results[i] = number(comparison.Key) <= number(comparison.Bound)
	}
	return results, c.err
}

func number(key Key) int {
	n, err := strconv.Atoi(key[0])
	if err != nil || len(key) != 1 {
		panic(fmt.Sprintf("the key %v", key))
	}
	return n
}

func upTo(xid uint64) Snapshot { return Snapshot{Xmin: xid + 1, Xmax: xid + 1} }

// threePieces end at 10, 20 and nothing, and see up to 100, 200 and 300.
func threePieces() Count {
	return Count{Pieces: []Piece{
		{Rows: 10, Last: Key{"10"}, Snapshot: upTo(100)},
		{Rows: 10, Last: Key{"20"}, Snapshot: upTo(200)},
		{Rows: 5, Snapshot: upTo(300)},
	}}
}

func TestLedgerCountsWhatNoPieceSaw(t *testing.T) {
	for _, c := range []struct {
		name   string
		change Change
		missed int64
		asked  bool
	}{
		{"seen by the first", Change{XID: 50, Delta: 1, Key: Key{"5"}}, 0, false},
		{"first seen by the second, in the first's range", Change{XID: 150, Delta: 1, Key: Key{"10"}}, 1, true},
		{"first seen by the second, in its own range", Change{XID: 150, Delta: 1, Key: Key{"11"}}, 0, true},
		{"first seen by the third, in the second's range", Change{XID: 250, Delta: -1, Key: Key{"20"}}, -1, true},
		{"first seen by the third, in its own range", Change{XID: 250, Delta: -1, Key: Key{"21"}}, 0, true},
		{"seen by none", Change{XID: 350, Delta: 1, Key: Key{"99"}}, 1, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			comparer := &integers{}
			ledger := NewLedger(threePieces(), comparer)
			if err := ledger.Add(t.Context(), []Change{c.change}); err != nil {
				t.Fatal(err)
			}
			if ledger.Missed() != c.missed {
				t.Errorf("%d missed, want %d", ledger.Missed(), c.missed)
			}
			if asked := len(comparer.calls) > 0; asked != c.asked {
				t.Errorf("compared its key: %t, want %t", asked, c.asked)
			}
		})
	}
}

func TestLedgerComparesAThousandKeysAtATime(t *testing.T) {
	comparer := &integers{}
	ledger := NewLedger(threePieces(), comparer)
	changes := make([]Change, 2500)
	for i := range changes {
		changes[i] = Change{XID: 150, Delta: 1, Key: Key{strconv.Itoa(1 + i%20)}}
	}
	if err := ledger.Add(t.Context(), changes); err != nil {
		t.Fatal(err)
	}
	var sizes []int
	for _, call := range comparer.calls {
		sizes = append(sizes, len(call))
	}
	if want := []int{1000, 1000, 500}; !slices.Equal(sizes, want) {
		t.Errorf("compared %v at a time, want %v", sizes, want)
	}
	if ledger.Missed() != 1250 {
		t.Errorf("%d missed, want 1250", ledger.Missed())
	}
}

func TestLedgerCountsNothingOfAFailedComparison(t *testing.T) {
	down := errors.New("the database is down")
	ledger := NewLedger(threePieces(), &integers{err: down})
	if err := ledger.Add(t.Context(), []Change{{XID: 350, Delta: 1, Key: Key{"1"}}, {XID: 150, Delta: 1, Key: Key{"1"}}}); !errors.Is(err, down) {
		t.Fatalf("adding changes failed with %v, want %v", err, down)
	}
	if ledger.Missed() != 0 {
		t.Errorf("%d missed of changes that failed, want 0", ledger.Missed())
	}
}

// transaction is one of the simulated table's: its changes are seen, and
// reach the topic, once it commits.
type transaction struct {
	xid     uint64
	changes []Change
	keys    map[int]bool
}

// simulation is a table under concurrent transactions, counted in pieces.
type simulation struct {
	random *rand.Rand
	rows   map[int]bool
	open   []*transaction
	next   uint64
	topic  []Change
}

const simulatedKeys = 200

func (s *simulation) begin() {
	s.open = append(s.open, &transaction{xid: s.next, keys: map[int]bool{}})
	s.next++
}

// locked says whether an open transaction changed the key, which makes
// others wait for it.
func (s *simulation) locked(key int) bool {
	return slices.ContainsFunc(s.open, func(tx *transaction) bool { return tx.keys[key] })
}

func (s *simulation) change(tx *transaction) {
	key := s.random.IntN(simulatedKeys)
	if s.locked(key) {
		return
	}
	tx.keys[key] = true
	if !s.rows[key] {
		tx.add(key, 1)
		return
	}
	tx.add(key, -1)
	if moved := s.random.IntN(simulatedKeys); s.random.IntN(2) == 0 && !s.rows[moved] && !s.locked(moved) {
		tx.keys[moved] = true
		tx.add(moved, 1)
	}
}

func (tx *transaction) add(key int, delta int64) {
	tx.changes = append(tx.changes, Change{XID: uint32(tx.xid), Delta: delta, Key: Key{strconv.Itoa(key)}})
}

func (s *simulation) end(tx *transaction, commit bool) {
	s.open = slices.DeleteFunc(s.open, func(other *transaction) bool { return other == tx })
	if !commit {
		return
	}
	for _, change := range tx.changes {
		if change.Delta > 0 {
			s.rows[number(change.Key)] = true
		} else {
			delete(s.rows, number(change.Key))
		}
	}
	s.topic = append(s.topic, tx.changes...)
}

func (s *simulation) step() {
	switch {
	case len(s.open) == 0 || len(s.open) < 6 && s.random.IntN(4) == 0:
		s.begin()
	case s.random.IntN(3) == 0:
		s.end(s.open[s.random.IntN(len(s.open))], s.random.IntN(5) > 0)
	default:
		s.change(s.open[s.random.IntN(len(s.open))])
	}
}

func (s *simulation) piece(after Key, size int) Piece {
	snapshot := Snapshot{Xmin: s.next, Xmax: s.next}
	for _, tx := range s.open {
		snapshot.Running = append(snapshot.Running, tx.xid)
		snapshot.Xmin = min(snapshot.Xmin, tx.xid)
	}
	piece := Piece{Snapshot: snapshot}
	for _, key := range slices.Sorted(maps.Keys(s.rows)) {
		if after != nil && key <= number(after) {
			continue
		}
		piece.Rows++
		if int(piece.Rows) == size {
			piece.Last = Key{strconv.Itoa(key)}
			break
		}
	}
	return piece
}

func TestTheLedgerIsExact(t *testing.T) {
	missed := 0
	for seed := range uint64(2000) {
		// The transactions pass 4 billion in every simulation.
		s := &simulation{random: rand.New(rand.NewPCG(seed, 1)), rows: map[int]bool{}, next: 1<<32 - 1 - seed%40}
		for range 200 {
			s.step()
		}
		var count Count
		var after Key
		for {
			piece := s.piece(after, 1+s.random.IntN(20))
			count.Pieces = append(count.Pieces, piece)
			if after = piece.Last; after == nil {
				break
			}
			for range s.random.IntN(30) {
				s.step()
			}
		}
		for range 50 {
			s.step()
		}
		ledger := NewLedger(count, &integers{})
		for changes := range slices.Chunk(s.topic, 7) {
			if err := ledger.Add(t.Context(), changes); err != nil {
				t.Fatal(err)
			}
		}
		if got := count.Rows() + ledger.Missed(); got != int64(len(s.rows)) {
			t.Fatalf("seed %d: %d rows in %d pieces and %d missed, want %d", seed, count.Rows(), len(count.Pieces), ledger.Missed(), len(s.rows))
		}
		if ledger.Missed() != 0 {
			missed++
		}
	}
	if missed < 1000 {
		t.Errorf("the pieces missed something in only %d of 2000 simulations", missed)
	}
}
