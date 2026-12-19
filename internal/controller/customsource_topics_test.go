package controller

import (
	"maps"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/ReneP92/changeport/internal/customsource"
)

func TestTopicStates(t *testing.T) {
	compact, deleteAndCompact, remove := "compact", "delete,compact", "delete"
	ends := kadm.ListedOffsets{
		"orders":   {0: {Topic: "orders", Partition: 0, Offset: 12}, 1: {Topic: "orders", Partition: 1, Offset: 7}},
		"profiles": {0: {Topic: "profiles", Partition: 0, Offset: 3}},
		"both":     {0: {Topic: "both", Partition: 0, Offset: 1}},
		"missing":  {-1: {Topic: "missing", Partition: -1, Err: kerr.UnknownTopicOrPartition}},
	}
	configs := kadm.ResourceConfigs{
		{Name: "orders", Configs: []kadm.Config{{Key: "cleanup.policy", Value: &remove}}},
		{Name: "profiles", Configs: []kadm.Config{{Key: "cleanup.policy", Value: &compact}}},
		{Name: "both", Configs: []kadm.Config{{Key: "cleanup.policy", Value: &deleteAndCompact}}},
		{Name: "missing", Err: kerr.UnknownTopicOrPartition},
	}
	states, err := topicStates(ends, configs)
	want := map[string]customsource.TopicState{
		"orders":   {Ends: map[int32]int64{0: 12, 1: 7}},
		"profiles": {Compacted: true, Ends: map[int32]int64{0: 3}},
		"both":     {Compacted: true, Ends: map[int32]int64{0: 1}},
	}
	if err != nil || !maps.EqualFunc(states, want, func(a, b customsource.TopicState) bool {
		return a.Compacted == b.Compacted && maps.Equal(a.Ends, b.Ends)
	}) {
		t.Errorf("topicStates = %v, %v; want %v", states, err, want)
	}

	// A topic whose settings the broker didn't give can't be checked.
	configs[0] = kadm.ResourceConfig{Name: "orders", Err: kerr.RequestTimedOut}
	if _, err := topicStates(ends, configs); err == nil {
		t.Error("topicStates passed a topic whose settings failed to read")
	}
	if _, err := topicStates(ends, configs[1:]); err == nil {
		t.Error("topicStates passed a topic without settings")
	}
	// A topic deleted between the two reads doesn't exist.
	configs[0] = kadm.ResourceConfig{Name: "orders", Err: kerr.UnknownTopicOrPartition}
	if states, err := topicStates(ends, configs); err != nil || len(states) != 2 {
		t.Errorf("topicStates with orders gone = %v, %v; want profiles and both", states, err)
	}
}
