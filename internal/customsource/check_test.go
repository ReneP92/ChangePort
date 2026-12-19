package customsource

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ReneP92/changeport/internal/schemaregistry"
)

type fakeTopics struct {
	states map[string]TopicState
	err    error
}

func (f *fakeTopics) Describe(_ context.Context, _ string, names []string) (map[string]TopicState, error) {
	if f.err != nil {
		return nil, f.err
	}
	found := map[string]TopicState{}
	for _, name := range names {
		if state, ok := f.states[name]; ok {
			found[name] = state
		}
	}
	return found, nil
}

type fakeRegistry struct {
	versions map[string][]schemaregistry.RegisteredSchema
	err      error
}

func (f *fakeRegistry) Subjects(context.Context, string) ([]string, error) {
	if f.err != nil {
		return nil, f.err
	}
	subjects := []string{}
	for subject := range f.versions {
		subjects = append(subjects, subject)
	}
	slices.Sort(subjects)
	return subjects, nil
}

func (f *fakeRegistry) Schemas(_ context.Context, _ string, subject string) ([]schemaregistry.RegisteredSchema, error) {
	return f.versions[subject], f.err
}

const (
	orderV1         = `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}`
	orderV2         = `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"note","type":"string","default":""}]}`
	orderV2Breaking = `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"qty","type":"int"}]}`
	key             = `{"type":"record","name":"Key","fields":[{"name":"id","type":"long"}]}`
	otherKey        = `{"type":"record","name":"Key","fields":[{"name":"id","type":"string"}]}`
)

func TestCheck(t *testing.T) {
	fresh := TopicState{Ends: map[int32]int64{0: 0}}
	for _, c := range []struct {
		name     string
		topic    string
		state    *TopicState
		postgres []string
		versions map[string][]schemaregistry.RegisteredSchema
		refusal  string
	}{
		{name: "a fresh topic", topic: "orders", state: &fresh},
		{name: "a topic with data", topic: "orders", state: &TopicState{Ends: map[int32]int64{0: 12, 1: 3}}},
		{name: "a missing topic", topic: "orders", refusal: "Topic orders does not exist. Create it, and it joins the source."},
		{name: "a compacted topic", topic: "orders", state: &TopicState{Compacted: true}, refusal: "Topic orders is compacted, and a source's topics keep every message."},
		{
			name: "a Postgres source's topic", topic: "app.public.orders", state: &fresh, postgres: []string{"app"},
			refusal: "Topic app.public.orders starts with app., the prefix of Postgres source app, and only that source writes it.",
		},
		{
			name: "a key with two versions", topic: "orders", state: &fresh,
			versions: map[string][]schemaregistry.RegisteredSchema{"orders-key": {{Version: 1, Schema: key}, {Version: 2, Schema: otherKey}}},
			refusal:  "The key of topic orders has 2 schema versions, and a source's topic keeps one.",
		},
		{
			name: "a subject of another naming", topic: "orders", state: &fresh,
			versions: map[string][]schemaregistry.RegisteredSchema{"orders-shop.Order": {{Version: 1, Schema: orderV1}}},
			refusal:  "Topic orders has schemas under orders-shop.Order, and a source's topic has them only under orders-key and orders-value.",
		},
		{
			name: "values that can't read each other", topic: "orders", state: &fresh,
			versions: map[string][]schemaregistry.RegisteredSchema{"orders-value": {{Version: 1, Schema: orderV1}, {Version: 2, Schema: orderV2}, {Version: 4, Schema: orderV2Breaking}}},
			refusal:  "Versions 1 and 4 of orders-value can't each read what the other wrote, and a source's topic keeps every version readable both ways.",
		},
		{
			name: "a value with references", topic: "orders", state: &fresh,
			versions: map[string][]schemaregistry.RegisteredSchema{"orders-value": {{Version: 1, Schema: orderV1, References: []schemaregistry.SchemaReference{{Name: "Line", Subject: "Line", Version: 1}}}}},
			refusal:  "Version 1 of orders-value refers to other subjects, and a source's topic has its records inline.",
		},
		{
			name: "values that read each other, and one key", topic: "orders", state: &fresh,
			versions: map[string][]schemaregistry.RegisteredSchema{
				"orders-key": {{Version: 1, Schema: key}}, "orders-value": {{Version: 1, Schema: orderV1}, {Version: 2, Schema: orderV2}},
				// Another topic's, whose name extends this one's.
				"orders-v2-value": {{Version: 1, Schema: orderV1}},
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			topics := &fakeTopics{states: map[string]TopicState{}}
			if c.state != nil {
				topics.states[c.topic] = *c.state
			}
			joinable, refusals, err := Check(t.Context(), topics, &fakeRegistry{versions: c.versions}, "customer-acme", c.postgres, []string{c.topic})
			if err != nil {
				t.Fatal(err)
			}
			if c.refusal != "" {
				if len(joinable) != 0 || !slices.Equal(refusals, []string{c.refusal}) {
					t.Errorf("Check = %v, %q; want refused with %q", joinable, refusals, c.refusal)
				}
				return
			}
			if state, ok := joinable[c.topic]; len(refusals) != 0 || !ok || len(state.Ends) != len(c.state.Ends) {
				t.Errorf("Check = %v, %q; want %s to join as %v", joinable, refusals, c.topic, *c.state)
			}
		})
	}
}

// The refusals come in the topics' order, those under a Postgres source's
// prefix first, as the controller has always written them.
func TestCheckSeveralTopics(t *testing.T) {
	topics := &fakeTopics{states: map[string]TopicState{"orders": {}, "log": {Compacted: true}, "app.x": {}}}
	joinable, refusals, err := Check(t.Context(), topics, &fakeRegistry{}, "customer-acme", []string{"app"}, []string{"log", "orders", "app.x", "missing"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"Topic app.x starts with app.", "Topic log is compacted", "Topic missing does not exist"}
	if len(refusals) != len(want) {
		t.Fatalf("refusals = %q, want %d", refusals, len(want))
	}
	for i := range want {
		if !strings.HasPrefix(refusals[i], want[i]) {
			t.Errorf("refusal %d = %q, want it to start with %q", i, refusals[i], want[i])
		}
	}
	if _, ok := joinable["orders"]; !ok || len(joinable) != 1 {
		t.Errorf("joinable = %v, want orders", joinable)
	}
}

// Without a registry, as before a customer's first source brings one up,
// the schemas are not checked: the controller checks them before the topic
// joins.
func TestCheckWithoutARegistry(t *testing.T) {
	topics := &fakeTopics{states: map[string]TopicState{"orders": {}}}
	joinable, refusals, err := Check(t.Context(), topics, nil, "customer-acme", nil, []string{"orders"})
	if _, ok := joinable["orders"]; err != nil || len(refusals) != 0 || !ok {
		t.Errorf("Check = %v, %q, %v; want orders to join", joinable, refusals, err)
	}
}

func TestCheckUnreachable(t *testing.T) {
	down := errors.New("connection refused")
	for _, c := range []struct {
		name     string
		topics   *fakeTopics
		registry *fakeRegistry
		what     string
	}{
		{"Kafka", &fakeTopics{err: down}, &fakeRegistry{}, "read the source's topics"},
		{"the registry", &fakeTopics{states: map[string]TopicState{"orders": {}}}, &fakeRegistry{err: down}, "reach the schema registry"},
	} {
		_, _, err := Check(t.Context(), c.topics, c.registry, "customer-acme", nil, []string{"orders"})
		var unreachable *UnreachableError
		if !errors.As(err, &unreachable) || unreachable.What != c.what || !errors.Is(err, down) {
			t.Errorf("%s down: Check = %v, want unreachable to %s", c.name, err, c.what)
		}
	}
}
