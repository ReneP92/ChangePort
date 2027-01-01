package rowcount

import "testing"

func TestWhatBecameOfThePartitions(t *testing.T) {
	first, second := Partition{ID: 10, Storage: "10"}, Partition{ID: 20, Storage: "20"}
	unused := Partition{ID: 30, Storage: "30", Unused: true}
	noted := Partitions{first, second}
	for _, c := range []struct {
		name   string
		before Partitions
		now    Partitions
		want   PartitionChange
	}{
		{"an ordinary table", nil, nil, PartitionsSame},
		{"the same", noted, Partitions{first, second}, PartitionsSame},
		{"a new one without rows", noted, Partitions{first, second, unused}, PartitionsSame},
		{"the first one, without rows", Partitions{}, Partitions{unused}, PartitionsSame},
		{"one noted without rows gets some", Partitions{first, unused}, Partitions{first, {ID: 30, Storage: "30"}}, PartitionsSame},
		{"a new one with rows", noted, Partitions{first, second, {ID: 30, Storage: "30"}}, PartitionsAdded},
		{"one with rows and one without", noted, Partitions{first, second, {ID: 25, Storage: "25"}, unused}, PartitionsAdded},
		{"one gone", noted, Partitions{first}, PartitionsChanged},
		{"one gone and a new one without rows", noted, Partitions{first, unused}, PartitionsChanged},
		{"one truncated", noted, Partitions{first, {ID: 20, Storage: "21", Unused: true}}, PartitionsChanged},
		{"a table attached that is older", noted, Partitions{{ID: 5, Storage: "5"}, first, second}, PartitionsChanged},
		{"all gone", noted, Partitions{}, PartitionsChanged},
		{"no longer partitioned", noted, nil, PartitionsChanged},
		{"partitioned since", nil, noted, PartitionsChanged},
	} {
		if got := c.now.Since(c.before.Note()); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
	if Partitions(nil).Note() != "" || (Partitions{}).Note() == "" {
		t.Error("a table without partitions yet is noted as an ordinary one")
	}
}
