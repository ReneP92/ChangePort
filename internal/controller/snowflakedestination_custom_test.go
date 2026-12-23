package controller

import (
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
)

// newCustomDestination is a destination of the custom source shop's topics.
func newCustomDestination(topics ...string) *v1alpha1.SnowflakeDestination {
	destination := newDestination()
	destination.Spec.Source, destination.Spec.Tables = "", nil
	destination.Spec.CustomSource, destination.Spec.Topics = "shop", topics
	return destination
}

// shopSource is the custom source shop, which writes topics, of which those
// joined have joined it.
func shopSource(writes []string, joined ...string) *v1alpha1.CustomSource {
	source := &v1alpha1.CustomSource{
		ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespaceName, Name: "shop"},
		Spec:       v1alpha1.CustomSourceSpec{ID: "s1h2o3", Topics: writes},
	}
	for _, topic := range joined {
		source.Status.Topics = append(source.Status.Topics, v1alpha1.CustomSourceTopic{
			Name: topic, JoinedAt: []v1alpha1.PartitionOffset{{Partition: 0, Offset: 4}},
		})
	}
	return source
}

func TestCustomDestinationLandsTheTopicsThatJoined(t *testing.T) {
	destination := newCustomDestination("orders.v1", "orders-v1", "refunds", "returns")
	d := newDestinationTest(t, destination, shopSource([]string{"orders.v1", "orders-v1", "refunds"}, "orders.v1", "orders-v1"))
	d.reconcile(destinationName)
	tables := d.get(destinationName).Status.Tables
	for i, want := range []struct{ name, warehouse, state, message string }{
		{"orders.v1", "ORDERS_V1", v1alpha1.TablePending, ""},
		{"orders-v1", "ORDERS_V1", v1alpha1.TableRefused, "Its warehouse table ORDERS_V1 would be topic orders.v1's too; deliver one of them in another destination, to another schema."},
		{"refunds", "REFUNDS", v1alpha1.TableRefused, "The topic refunds has not joined the source shop yet; the source's page says why."},
		{"returns", "RETURNS", v1alpha1.TableRefused, "The source shop does not write the topic returns; add it to the source first."},
	} {
		got := tables[i]
		if got.Schema != "" || got.Name != want.name || got.WarehouseTable != want.warehouse || got.State != want.state || got.Message != want.message {
			t.Errorf("table %d: %+v, want %+v", i, got, want)
		}
	}
	ready := destinationCondition(t, d.get(destinationName), v1alpha1.ConditionReady)
	if ready.Reason != v1alpha1.DestinationReasonStarting {
		t.Errorf("Ready = %+v, want Starting", ready)
	}
	if checked := d.warehouses.targets[0].Tables; !slices.Equal(checked, []string{"ORDERS_V1"}) {
		t.Errorf("checked the tables %v, want only those that land", checked)
	}
	var source v1alpha1.CustomSource
	if err := d.client.Get(t.Context(), client.ObjectKey{Namespace: sourcesNamespaceName, Name: "shop"}, &source); err != nil {
		t.Fatal(err)
	}
	if requests := d.reconciler.destinationsOfSource(t.Context(), &source); len(requests) != 1 || requests[0].Name != destinationName {
		t.Errorf("a changed custom source reconciles %v, want its destination", requests)
	}
	postgres := newSource()
	postgres.Name = "shop"
	if requests := d.reconciler.destinationsOfSource(t.Context(), postgres); len(requests) != 0 {
		t.Errorf("a Postgres source of the custom source's name reconciles %v, want none", requests)
	}

	// A topic that landed and leaves its source stops, its rows kept, and
	// resumes once it joins again: the sink stops it if messages were
	// written to it meanwhile (internal/sink, positionProblem).
	landed := d.get(destinationName)
	landed.Status.Tables[0].State, landed.Status.Tables[0].RowsMerged = v1alpha1.TableMerging, 7
	if err := d.client.Status().Update(t.Context(), landed); err != nil {
		t.Fatal(err)
	}
	setSource := func(writes []string, joined ...string) {
		t.Helper()
		want := shopSource(writes, joined...)
		source.Spec, source.Status = want.Spec, want.Status
		if err := d.client.Update(t.Context(), &source); err != nil {
			t.Fatal(err)
		}
	}
	for _, step := range []struct {
		writes, joined []string
		state, message string
	}{
		{[]string{"refunds"}, nil, v1alpha1.TableRefused, "The source shop no longer writes the topic orders.v1, so it stopped; its warehouse table ORDERS_V1 keeps its rows."},
		{[]string{"orders.v1", "refunds"}, nil, v1alpha1.TableRefused, "The topic orders.v1 is joining the source shop again, so it stopped until it does; its warehouse table ORDERS_V1 keeps its rows."},
		{[]string{"orders.v1", "refunds"}, []string{"orders.v1"}, v1alpha1.TablePending, ""},
	} {
		setSource(step.writes, step.joined...)
		d.now = d.now.Add(time.Minute)
		for range 2 {
			d.reconcile(destinationName)
			orders := d.get(destinationName).Status.Tables[0]
			if orders.State != step.state || orders.Message != step.message || orders.RowsMerged != 7 || orders.MissedChangesSince != nil {
				t.Errorf("orders.v1, the source writing %v and %v joined: %+v, want %s %q", step.writes, step.joined, orders, step.state, step.message)
			}
		}
	}
}

func TestCustomDestinationWaitsForItsSource(t *testing.T) {
	// A Postgres source of the custom source's name is not it.
	postgres := newSource()
	postgres.Name = "shop"
	d := newDestinationTest(t, newCustomDestination("orders"), postgres)
	d.reconcile(destinationName)
	ready := destinationCondition(t, d.get(destinationName), v1alpha1.ConditionReady)
	if ready.Reason != v1alpha1.DestinationReasonWaitingForSource || ready.Message != "The source shop does not exist." {
		t.Errorf("Ready = %+v", ready)
	}
}

// Two destinations of one custom source into one schema: the later gives
// way; a Postgres source's destination there does not.
func TestCustomDestinationsShareNoSchema(t *testing.T) {
	later := newCustomDestination("payments")
	later.Name, later.UID, later.CreationTimestamp = "later", "later-uid", metav1.NewTime(testNow)
	postgres := newDestination()
	postgres.Name, postgres.UID, postgres.CreationTimestamp = "postgres", "postgres-uid", metav1.NewTime(testNow)
	d := newDestinationTest(t, newCustomDestination("orders"), later, postgres, shopSource([]string{"orders", "payments"}, "orders", "payments"), destinationSource())
	for _, name := range []string{destinationName, "later", "postgres"} {
		d.reconcile(name)
	}
	ready := destinationCondition(t, d.get("later"), v1alpha1.ConditionReady)
	if want := "The destination app-snowflake already delivers the source shop into ANALYTICS.APP. Add the topics to it, or deliver them to another schema."; ready.Reason != v1alpha1.DestinationReasonRefused || ready.Message != want {
		t.Errorf("later: Ready = %+v, want refused with %q", ready, want)
	}
	for _, name := range []string{destinationName, "postgres"} {
		if ready := destinationCondition(t, d.get(name), v1alpha1.ConditionReady); ready.Reason == v1alpha1.DestinationReasonRefused {
			t.Errorf("%s: Ready = %+v, want it not refused", name, ready)
		}
	}
}
