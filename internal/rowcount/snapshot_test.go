package rowcount

import (
	"testing"
)

func TestSnapshotSees(t *testing.T) {
	for text, want := range map[string]map[uint64]bool{
		"100:105:101,103": {99: true, 100: true, 101: false, 102: true, 103: false, 104: true, 105: false, 106: false},
		"100:100:":        {99: true, 100: false},
		"4294967290:4294967300:4294967296": {
			4294967289: true, 4294967295: true, 4294967296: false, 4294967297: true, 4294967300: false,
		},
	} {
		snapshot, err := ParseSnapshot(text)
		if err != nil {
			t.Fatal(err)
		}
		for xid, sees := range want {
			if snapshot.Sees(xid) != sees {
				t.Errorf("%s sees %d: %t, want %t", text, xid, !sees, sees)
			}
		}
	}
}

func TestParseSnapshotRefusesOtherTexts(t *testing.T) {
	for _, text := range []string{"", "100", "100:105", "a:105:", "100:b:", "100:105:c", "100:105:101,", "105:100:", "100:105:101:"} {
		if snapshot, err := ParseSnapshot(text); err == nil {
			t.Errorf("%q is read as %v", text, snapshot)
		}
	}
}

func TestWidenTakesTheNearestTransaction(t *testing.T) {
	const wrap = uint64(1) << 32
	for _, c := range []struct {
		xmax uint64
		xid  uint32
		want uint64
	}{
		{wrap + 10, 5, wrap + 5},
		{wrap + 10, 4294967290, 4294967290},
		{wrap - 10, 5, wrap + 5},
		{wrap - 10, 4294967280, 4294967280},
		{1000, 990, 990},
		{1000, 1010, 1010},
		// There is none before the first.
		{1000, 4294967290, 4294967290},
		{3*wrap + 7, 4294967295, 3*wrap - 1},
	} {
		if got := (Snapshot{Xmin: c.xmax, Xmax: c.xmax}).Widen(c.xid); got != c.want {
			t.Errorf("up to %d, %d is %d, want %d", c.xmax, c.xid, got, c.want)
		}
	}
}
