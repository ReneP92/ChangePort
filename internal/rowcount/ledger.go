package rowcount

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"
)

// Key is a row's primary key: the texts of its columns, in the key's order,
// as Postgres reads them.
type Key []string

// Piece is the count of the rows after the last piece's end.
type Piece struct {
	Rows int64
	// Last is the key the piece ended with, or the end of its range; nil
	// for one that counted to the table's end.
	Last     Key
	Snapshot Snapshot
	// Range is the index of the range it counted, of those asked for.
	Range int
}

// Range is the keys after After, up to To and with it. A nil end is open.
type Range struct {
	After, To Key
}

// Count is a table counted in pieces, one after the other.
type Count struct {
	Pieces             []Piece
	StartedAt, EndedAt time.Time
	// Partitions tells whether the table's partitions have changed since
	// another count (TableShape).
	Partitions string
}

// Rows returns the rows the pieces counted, each as of its own snapshot.
func (c Count) Rows() int64 {
	var rows int64
	for _, piece := range c.Pieces {
		rows += piece.Rows
	}
	return rows
}

// Change is a row that a transaction added to the table or took from it.
type Change struct {
	// XID is the lower half of the transaction's ID.
	XID uint32
	// Delta is 1 for a row added and -1 for one taken away.
	Delta int64
	Key   Key
}

// Comparison asks whether a key sorts at or below a bound.
type Comparison struct {
	Key, Bound Key
}

// Comparer compares keys in the order the pieces were counted in.
type Comparer interface {
	// AtOrBelow answers each comparison, in their order.
	AtOrBelow(ctx context.Context, comparisons []Comparison) ([]bool, error)
}

// maxComparisons is how many keys a ledger has compared at a time.
const maxComparisons = 1000

// Ledger works out what the pieces of a count missed of the changes made
// meanwhile.
//
// Each piece sees every transaction the ones before it saw. So a
// transaction has a first piece that saw it, and that piece and those after
// it counted its changes, in their own ranges of keys. Missing are those of
// its changes that fall in the ranges before.
type Ledger struct {
	pieces   []Piece
	comparer Comparer
	missed   int64
}

// NewLedger returns the ledger of a count, without changes.
func NewLedger(count Count, comparer Comparer) *Ledger {
	return &Ledger{pieces: count.Pieces, comparer: comparer}
}

// Missed returns how many rows the changes added that no piece counted,
// less those they took away that one did.
func (l *Ledger) Missed() int64 { return l.missed }

// Add adds changes that committed, in any order, each once, of keys in the
// ranges that were counted. When it fails, it has added none of them.
func (l *Ledger) Add(ctx context.Context, changes []Change) error {
	if len(l.pieces) == 0 {
		return errors.New("a count without pieces")
	}
	latest := l.pieces[len(l.pieces)-1].Snapshot
	var missed int64
	var deltas []int64
	var comparisons []Comparison
	for _, change := range changes {
		xid := latest.Widen(change.XID)
		first := sort.Search(len(l.pieces), func(i int) bool { return l.pieces[i].Snapshot.Sees(xid) })
		switch first {
		case 0:
		case len(l.pieces):
			missed += change.Delta
		default:
			deltas = append(deltas, change.Delta)
			comparisons = append(comparisons, Comparison{Key: change.Key, Bound: l.pieces[first-1].Last})
		}
	}
	for chunk := range slices.Chunk(comparisons, maxComparisons) {
		before, err := l.comparer.AtOrBelow(ctx, chunk)
		if err != nil {
			return fmt.Errorf("comparing keys: %w", err)
		}
		if len(before) != len(chunk) {
			return fmt.Errorf("comparing %d keys gave %d answers", len(chunk), len(before))
		}
		for i, missing := range before {
			if missing {
				missed += deltas[i]
			}
		}
		deltas = deltas[len(chunk):]
	}
	l.missed += missed
	return nil
}
