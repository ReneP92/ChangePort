package rowcount

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// Order is the order of a key of one number, UUID or date, which needs no
// Postgres to tell, unlike a text's.
type Order struct {
	kind string
}

// OrderOf returns a key's order, or false for one that only Postgres knows.
func OrderOf(key []KeyColumn) (Order, bool) {
	if len(key) != 1 {
		return Order{}, false
	}
	switch kind := key[0].Type; kind {
	case "int2", "int4", "int8", "numeric", "uuid", "date":
		return Order{kind: kind}, true
	}
	return Order{}, false
}

// Compare returns -1, 0 or 1 as a sorts before, as or after b, two values as
// Postgres writes them.
func (o Order) Compare(a, b string) (int, error) {
	switch o.kind {
	case "uuid":
		return strings.Compare(a, b), nil
	case "numeric":
		// NaN is above every number.
		if a == "NaN" || b == "NaN" {
			return cmp.Compare(strings.Count(a, "NaN"), strings.Count(b, "NaN")), nil
		}
		x, okX := new(big.Rat).SetString(a)
		y, okY := new(big.Rat).SetString(b)
		if !okX || !okY {
			return 0, fmt.Errorf("%q and %q are not both numbers", a, b)
		}
		return x.Cmp(y), nil
	}
	read := func(text string) (int64, error) { return strconv.ParseInt(text, 10, 64) }
	if o.kind == "date" {
		read = dateOrder
	}
	x, err := read(a)
	if err != nil {
		return 0, err
	}
	y, err := read(b)
	if err != nil {
		return 0, err
	}
	return cmp.Compare(x, y), nil
}

// dateOrder is a number that rises with dates.
func dateOrder(text string) (int64, error) {
	switch text {
	case "infinity":
		return math.MaxInt64, nil
	case "-infinity":
		return math.MinInt64, nil
	}
	date, bc := strings.CutSuffix(text, " BC")
	var year, month, day int64
	if _, err := fmt.Sscanf(date, "%d-%d-%d", &year, &month, &day); err != nil {
		return 0, fmt.Errorf("%q is not a date: %w", text, err)
	}
	if bc {
		year = 1 - year
	}
	return (year*12+month-1)*31 + day, nil
}

// AtOrBelow makes an Order a Comparer.
func (o Order) AtOrBelow(_ context.Context, comparisons []Comparison) ([]bool, error) {
	answers := make([]bool, len(comparisons))
	for i, c := range comparisons {
		if len(c.Key) != 1 || len(c.Bound) != 1 {
			return nil, fmt.Errorf("keys of %d and %d columns, want 1", len(c.Key), len(c.Bound))
		}
		order, err := o.Compare(c.Key[0], c.Bound[0])
		if err != nil {
			return nil, err
		}
		answers[i] = order <= 0
	}
	return answers, nil
}
