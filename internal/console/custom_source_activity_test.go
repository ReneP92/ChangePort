package console

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/metrics"
)

// writer is a client of a custom source's user, as it reports what it
// writes to a topic.
type writer struct {
	user, clientID, topic                     string
	bytes, records, instances, errors, failed float64
	// firstPush is a client that pushed its metrics once, of which the
	// store has no rate yet.
	firstPush bool
}

// userMetrics are what the brokers measure of custom sources' users, by
// user, and what their clients report; each query answers for the filter's
// user alone, as the store's selectors do, and the others as fakeMetrics.
type userMetrics struct {
	fakeMetrics
	rates      map[string]float64
	lastWrites map[string]time.Time
	writers    []writer
	down       bool
}

func (m *userMetrics) Instant(ctx context.Context, tenant string, q metrics.Query, filter metrics.Filter, at time.Time) ([]metrics.Series, error) {
	if m.down {
		return nil, errors.New("the metrics store does not answer")
	}
	one := func(v float64, labels ...string) metrics.Series {
		s := metrics.Series{Labels: map[string]string{}, Points: []metrics.Point{{Time: at, Value: v}}}
		for i := 0; i < len(labels); i += 2 {
			s.Labels[labels[i]] = labels[i+1]
		}
		return s
	}
	var out []metrics.Series
	switch q {
	case metrics.UserBytesIn:
		for user, rate := range m.rates {
			if filter.User == "" || filter.User == user {
				out = append(out, one(rate, "user", user))
			}
		}
		return out, nil
	case metrics.UserLastWrite:
		for user, at := range m.lastWrites {
			if filter.User == "" || filter.User == user {
				out = append(out, one(float64(at.Unix()), "user", user))
			}
		}
		return out, nil
	}
	reported := map[metrics.Query]func(writer) float64{
		metrics.ProducerBytes:       func(w writer) float64 { return w.bytes },
		metrics.ProducerRecords:     func(w writer) float64 { return w.records },
		metrics.ProducerInstances:   func(w writer) float64 { return w.instances },
		metrics.ProducerTopicErrors: func(w writer) float64 { return w.errors },
		metrics.ProducerErrors:      func(w writer) float64 { return w.errors + w.failed },
	}[q]
	if reported == nil {
		return m.fakeMetrics.Instant(ctx, tenant, q, filter, at)
	}
	for _, w := range m.writers {
		if filter.User != "" && filter.User != w.user || w.firstPush && (q == metrics.ProducerBytes || q == metrics.ProducerRecords) {
			continue
		}
		labels := []string{"principal", "User:" + w.user, "client_id", w.clientID, "topic", w.topic}
		if q == metrics.ProducerErrors {
			labels = labels[:4]
		}
		out = append(out, one(reported(w), labels...))
	}
	return out, nil
}

// customSourceNamed is a custom source of the name and topics, created at a
// time, whose user is made.
func customSourceNamed(name string, created time.Time, topics ...string) v1alpha1.CustomSource {
	return v1alpha1.CustomSource{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(created)},
		Spec:       v1alpha1.CustomSourceSpec{Topics: topics},
		Status: v1alpha1.CustomSourceStatus{Phase: v1alpha1.CustomSourceReady, Conditions: []metav1.Condition{{
			Type: v1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1alpha1.CustomSourceReady,
		}}},
	}
}

// A custom source writes while the brokers measure bytes of its user, is
// idle since its last write once they don't, and waits for its first write
// until then, as far back as the metrics store keeps samples; what an
// earlier source of its name wrote is not its.
func TestCustomSourcesSayWhetherTheyWrite(t *testing.T) {
	f := newFixture(t)
	now := time.Now()
	stopped := now.Add(-3 * time.Hour).Truncate(time.Second)
	f.customSources.sources["acme"] = []v1alpha1.CustomSource{
		customSourceNamed("writer", now.Add(-24*time.Hour), "orders"),
		customSourceNamed("stopped", now.Add(-24*time.Hour), "orders"),
		customSourceNamed("fresh", now.Add(-time.Hour), "orders"),
		customSourceNamed("reborn", now.Add(-time.Hour), "orders"),
		customSourceNamed("old", now.Add(-40*24*time.Hour), "orders"),
	}
	f.server.metrics = &userMetrics{
		rates: map[string]float64{"source-writer": 1500, "source-stopped": 0, "source-fresh": 0, "admin": 9000},
		lastWrites: map[string]time.Time{
			"source-writer": now.Add(-time.Minute), "source-stopped": stopped, "source-reborn": now.Add(-2 * time.Hour),
		},
	}
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	status, body := send(t, f.handler, http.MethodGet, "/api/customer/sources", member, "")
	if status != 200 {
		t.Fatalf("listing the sources = %d %s", status, body)
	}
	got := map[string]string{}
	for _, source := range decode[api.SourceList](t, body).Sources {
		custom, err := source.AsCustomSource()
		if err != nil || custom.Activity == nil {
			t.Fatalf("source %+v has no activity: %v", source, err)
		}
		got[custom.Name] = string(custom.Activity.State)
		if a := custom.Activity; a.LastWriteAt != nil {
			got[custom.Name] += " since " + a.LastWriteAt.Format(time.RFC3339)
		}
		if a := custom.Activity; a.BytesPerSecond > 0 {
			got[custom.Name] += fmt.Sprintf(" at %g B/s", a.BytesPerSecond)
		}
	}
	want := map[string]string{
		"writer": "writing at 1500 B/s", "stopped": "idle since " + stopped.UTC().Format(time.RFC3339),
		"fresh": "waiting", "reborn": "waiting", "old": "idle",
	}
	for name, state := range want {
		if got[name] != state {
			t.Errorf("%s is %q, want %q", name, got[name], state)
		}
	}

	// One source's page asks for its user alone.
	status, body = send(t, f.handler, http.MethodGet, "/api/customer/sources/stopped", member, "")
	if a := customSource(t, body).Activity; status != 200 || a == nil || a.State != api.CustomSourceActivityStateIdle || !a.LastWriteAt.Equal(stopped) {
		t.Errorf("the stopped source's page = %d %s", status, body)
	}
}

// Without the metrics store, the sources are listed without their activity.
func TestCustomSourcesWithoutTheMetricsStore(t *testing.T) {
	f := newFixture(t)
	f.customSources.sources["acme"] = []v1alpha1.CustomSource{customSourceNamed("writer", time.Now(), "orders")}
	f.server.metrics = &userMetrics{down: true}
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	status, body := send(t, f.handler, http.MethodGet, "/api/customer/sources", member, "")
	if status != 200 || strings.Contains(body, "activity") {
		t.Errorf("listing the sources = %d %s, want them without activity", status, body)
	}
	status, body = send(t, f.handler, http.MethodGet, "/api/customer/sources/writer", member, "")
	if status != 200 || customSource(t, body).Activity != nil {
		t.Errorf("the source's page = %d %s, want it without activity", status, body)
	}
	status, body = send(t, f.handler, http.MethodGet, "/api/customer/sources/writer/activity", member, "")
	if status != http.StatusServiceUnavailable || !strings.Contains(body, "show again once it can") {
		t.Errorf("the source's activity = %d %s, want it unavailable", status, body)
	}
	for _, warning := range []string{"could not read what custom sources write", "could not read what a custom source's clients report"} {
		if !strings.Contains(f.log.String(), warning) {
			t.Errorf("no warning %q in %s", warning, f.log.String())
		}
	}
}

// Each custom source shows what its own clients report, per topic and
// client, and no other source's: two sources write a topic each, and both
// write one more.
func TestCustomSourceActivityIsItsOwn(t *testing.T) {
	f := newFixture(t)
	f.customSources.sources["acme"] = []v1alpha1.CustomSource{
		customSourceNamed("checkout", time.Now(), "orders", "refunds"),
		customSourceNamed("billing", time.Now(), "invoices", "orders"),
	}
	f.sources.addApp("public.orders")
	f.server.metrics = &userMetrics{writers: []writer{
		{user: "source-checkout", clientID: "checkout-api", topic: "orders", bytes: 2000, records: 20, instances: 2, errors: 0.5},
		{user: "source-checkout", clientID: "checkout-batch", topic: "orders", bytes: 4000, records: 4, instances: 1, failed: 1},
		{user: "source-billing", clientID: "billing-api", topic: "invoices", bytes: 700, records: 7, instances: 1},
		{user: "source-billing", clientID: "billing-api", topic: "orders", bytes: 300, records: 3, instances: 1, errors: 2},
		// A topic the source no longer writes.
		{user: "source-checkout", clientID: "checkout-api", topic: "old", bytes: 10, records: 1, instances: 1},
		// A client that just started, which shows once it has a rate.
		{user: "source-checkout", clientID: "checkout-new", topic: "orders", instances: 1, firstPush: true},
	}}
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	status, body := send(t, f.handler, http.MethodGet, "/api/customer/sources/checkout/activity", member, "")
	if status != 200 {
		t.Fatalf("checkout's activity = %d %s", status, body)
	}
	checkout := decode[api.CustomSourceActivityDetail](t, body)
	want := api.CustomSourceActivityDetail{
		ErrorsPerSecond: 1.5,
		Topics: []api.CustomSourceTopicActivity{
			{Name: "orders", BytesPerSecond: 6000, RecordsPerSecond: 24, ErrorsPerSecond: 0.5, Clients: []api.CustomSourceClient{
				{ClientId: "checkout-batch", Instances: 1, BytesPerSecond: 4000, RecordsPerSecond: 4},
				{ClientId: "checkout-api", Instances: 2, BytesPerSecond: 2000, RecordsPerSecond: 20},
			}},
			{Name: "refunds", Clients: []api.CustomSourceClient{}},
		},
	}
	if !reflect.DeepEqual(checkout, want) {
		t.Errorf("checkout's activity =\n%+v\nwant\n%+v", checkout, want)
	}
	status, body = send(t, f.handler, http.MethodGet, "/api/customer/sources/billing/activity", member, "")
	billing := decode[api.CustomSourceActivityDetail](t, body)
	if status != 200 || len(billing.Topics) != 2 || billing.Topics[0].BytesPerSecond != 700 || billing.Topics[1].BytesPerSecond != 300 ||
		len(billing.Topics[1].Clients) != 1 || billing.Topics[1].Clients[0].ClientId != "billing-api" || billing.ErrorsPerSecond != 2 {
		t.Errorf("billing's activity = %d %s", status, body)
	}
	for _, name := range []string{"app", "missing"} {
		if status, body := send(t, f.handler, http.MethodGet, "/api/customer/sources/"+name+"/activity", member, ""); status != 404 {
			t.Errorf("%s's activity = %d %s, want 404", name, status, body)
		}
	}
}
