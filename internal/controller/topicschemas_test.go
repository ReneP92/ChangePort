package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc/schemachange"
)

func decimalPrice(scale int) string {
	return fmt.Sprintf(`{"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":%d}}`, scale)
}

func stringField(name string) string {
	return fmt.Sprintf(`{"name":%q,"type":["null","string"],"default":null}`, name)
}

// registerOrder registers a version of topic orders' value, the record
// itself, as a customer's program does.
func (f *fakeRegistry) registerOrder(fields ...string) {
	f.register("orders-value", `{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"id","type":"long"},`+strings.Join(fields, ",")+`]}`)
}

// customSourceOf is a custom source that writes topics, each joined.
func customSourceOf(name string, topics ...string) *v1alpha1.CustomSource {
	source := &v1alpha1.CustomSource{
		ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespaceName, Name: name, UID: types.UID("uid-" + name), Finalizers: []string{v1alpha1.CustomSourceFinalizer}},
		Spec:       v1alpha1.CustomSourceSpec{ID: "x1y2z3", Topics: topics},
	}
	for _, topic := range topics {
		source.Status.Topics = append(source.Status.Topics, v1alpha1.CustomSourceTopic{Name: topic, JoinedAt: []v1alpha1.PartitionOffset{}})
	}
	return source
}

func topicSchemasOf(topic string) *v1alpha1.TopicSchemas {
	return &v1alpha1.TopicSchemas{
		ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespaceName, Name: v1alpha1.TopicSchemasName(topic), UID: types.UID("uid-of-" + topic)},
		Spec:       v1alpha1.TopicSchemasSpec{Topic: topic},
	}
}

// topicFixture follows topic orders' schemas, with a registry, a recorder
// and the time, which a test moves.
type topicFixture struct {
	client.Client
	reconciler *TopicSchemasReconciler
	registry   *fakeRegistry
	recorded   *recordedEvents
	now        time.Time
}

func followOrders(t *testing.T, objects ...client.Object) *topicFixture {
	t.Helper()
	t.Cleanup(func() { schemaChangesUnacknowledged.Reset() })
	f := &topicFixture{registry: &fakeRegistry{}, recorded: &recordedEvents{}, now: testNow}
	f.Client = fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objects...).
		WithStatusSubresource(&v1alpha1.CustomSource{}, &v1alpha1.TopicSchemas{}).Build()
	f.restart()
	return f
}

// restart makes a reconciler anew, as a provisioner that restarted does.
func (f *topicFixture) restart() {
	f.reconciler = &TopicSchemasReconciler{Client: f.Client, Registry: f.registry, Events: f.recorded, Interval: time.Minute, Now: func() time.Time { return f.now }}
}

func (f *topicFixture) reconcile(t *testing.T) ctrl.Result {
	t.Helper()
	result, err := f.reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(topicSchemasOf("orders"))})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// look reconciles the topic an interval later, when its schemas are due.
func (f *topicFixture) look(t *testing.T) {
	t.Helper()
	f.now = f.now.Add(time.Minute)
	if result := f.reconcile(t); result.RequeueAfter != time.Minute {
		t.Errorf("looks again after %v, want a minute", result.RequeueAfter)
	}
}

func (f *topicFixture) orders(t *testing.T) *v1alpha1.TopicSchemas {
	t.Helper()
	var schemas v1alpha1.TopicSchemas
	if err := f.Get(t.Context(), client.ObjectKeyFromObject(topicSchemasOf("orders")), &schemas); err != nil {
		t.Fatal(err)
	}
	return &schemas
}

// kept are the topic's kept changes, such as "Value 2 Dangerous".
func (f *topicFixture) kept(t *testing.T) []string {
	t.Helper()
	var kept []string
	for _, c := range f.orders(t).Status.SchemaChanges {
		text := fmt.Sprintf("%s %d %s", c.Part, c.Version, c.Severity)
		if c.AcknowledgedBy != "" {
			text += " by " + c.AcknowledgedBy
		}
		kept = append(kept, text)
	}
	return kept
}

// acknowledge leaves acknowledgements as the console does.
func (f *topicFixture) acknowledge(t *testing.T, versions ...int) {
	t.Helper()
	var acknowledgements []v1alpha1.SchemaChangeAcknowledgement
	for _, version := range versions {
		acknowledgements = append(acknowledgements, v1alpha1.SchemaChangeAcknowledgement{Part: v1alpha1.SchemaPartValue, Version: version, By: "user_3", At: metav1.NewTime(testNow)})
	}
	value, err := json.Marshal(acknowledgements)
	if err != nil {
		t.Fatal(err)
	}
	schemas := f.orders(t)
	schemas.Annotations = map[string]string{v1alpha1.SchemaAcknowledgementsAnnotation: string(value)}
	if err := f.Update(t.Context(), schemas); err != nil {
		t.Fatal(err)
	}
}

func unacknowledged(topic, severity string) float64 {
	return testutil.ToFloat64(schemaChangesUnacknowledged.WithLabelValues("acme", "custom", "", "", topic, severity))
}

// What the registry's rules let through and still hurts consumers warns:
// a decimal's scale and a rename, of the value record itself. A safe change
// is on the timeline alone, and what was there before the first look on
// neither.
func TestTopicSchemaChanges(t *testing.T) {
	f := followOrders(t, customSourceOf("shop", "orders"), topicSchemasOf("orders"))
	f.registry.registerOrder(decimalPrice(0))
	f.registry.registerOrder(decimalPrice(2))
	f.registry.register("orders-key", `{"type":"record","name":"Key","fields":[{"name":"id","type":"long"}]}`)
	f.reconcile(t)
	if versions := f.orders(t).Status.SchemaVersions; versions == nil || versions.Value != 2 || versions.Key != 1 || len(f.recorded.events) != 0 {
		t.Fatalf("the first look took versions %+v and recorded %q; want the latest, and nothing", versions, f.recorded.messages())
	}

	f.registry.registerOrder(decimalPrice(2), stringField("status"))
	f.registry.registerOrder(decimalPrice(4), stringField("status"))
	f.registry.registerOrder(decimalPrice(4), stringField("state"))
	f.reconcile(t)
	if n := len(f.recorded.events); n != 0 {
		t.Errorf("%d events before the topic's schemas are due again, want none", n)
	}
	f.look(t)
	if got, want := f.kept(t), []string{"Value 4 Dangerous", "Value 5 Dangerous"}; !slices.Equal(got, want) {
		t.Errorf("kept %q, want %q", got, want)
	}
	wantMessages := []string{
		"Topic orders changed: field status was added. Consumers on either schema read every message.",
		"Topic orders changed: field price went from decimal(12,2) to decimal(12,4). A consumer on a fixed schema, as with classes generated from it, can read field price's values without an error, but 100 times too large on the previous schema, such as 6.5000 as 650.00, and 100 times too small on the new one, such as 6.50 as 0.0650.",
		"Topic orders changed: field status looks renamed to state. Consumers read field status as null in new messages, and field state as null in older ones.",
	}
	if got := f.recorded.messages(); !slices.Equal(got, wantMessages) {
		t.Errorf("events %q\nwant   %q", got, wantMessages)
	}
	for i, e := range f.recorded.events {
		if e.Tenant != "acme" || e.Topic != "orders" || e.Table != "" || !e.Time.Equal(f.now.Add(time.Duration(i)*time.Millisecond)) {
			t.Errorf("event %d = %+v; want acme's, of topic orders alone, a millisecond after the one before", i, e)
		}
	}
	if n := unacknowledged("orders", "Dangerous"); n != 2 {
		t.Errorf("%v dangerous changes counted, want 2", n)
	}

	f.restart()
	f.look(t)
	if len(f.recorded.events) != 3 || len(f.kept(t)) != 2 {
		t.Errorf("after a restart, %d events and changes %q; want no more", len(f.recorded.events), f.kept(t))
	}
}

// Two sources that write one topic share its history: a change warns once,
// and is acknowledged once, whichever source goes.
func TestTopicOfTwoSourcesWarnsOnce(t *testing.T) {
	f := followOrders(t, customSourceOf("shop", "orders"), customSourceOf("returns", "orders", "refunds"), topicSchemasOf("orders"))
	f.registry.registerOrder(decimalPrice(2))
	f.reconcile(t)
	f.registry.registerOrder(decimalPrice(4))
	f.look(t)
	if n := len(f.recorded.events); n != 1 {
		t.Errorf("%d events of one change, want 1", n)
	}
	if n := testutil.CollectAndCount(schemaChangesUnacknowledged); n != 1 {
		t.Errorf("%d series, want one for the topic", n)
	}

	f.acknowledge(t, 2, 7)
	f.reconcile(t)
	if got, want := f.kept(t), []string{"Value 2 Dangerous by user_3"}; !slices.Equal(got, want) {
		t.Errorf("kept %q, want %q", got, want)
	}
	if value, ok := f.orders(t).Annotations[v1alpha1.SchemaAcknowledgementsAnnotation]; ok {
		t.Errorf("the acknowledgements %s stay in the annotation once in the status", value)
	}
	if n := testutil.CollectAndCount(schemaChangesUnacknowledged); n != 0 {
		t.Errorf("%d series once acknowledged, want none", n)
	}

	shop := customSourceOf("shop", "orders")
	if err := f.Delete(t.Context(), shop); err != nil {
		t.Fatal(err)
	}
	f.look(t)
	if got := f.kept(t); len(got) != 1 {
		t.Errorf("kept %q once one of the two sources is being deleted, want its history as it was", got)
	}
}

func TestTopicSchemaEventSurvivesAFailedAcknowledgement(t *testing.T) {
	f := followOrders(t, topicSchemasOf("orders"), customSourceOf("shop", "orders"))
	f.registry.registerOrder(decimalPrice(2))
	f.look(t)
	f.registry.registerOrder(decimalPrice(3))
	f.look(t)
	f.registry.registerOrder(decimalPrice(4))
	f.acknowledge(t, 2)
	f.reconciler.Client = failingFirstPatch(f.Client)

	f.now = f.now.Add(time.Minute)
	f.reconcile(t)
	want := []string{"schema-uid-of-orders-orders-Value-2", "schema-uid-of-orders-orders-Value-3"}
	if versions := eventVersions(f.recorded); !slices.Equal(versions, want) {
		t.Errorf("events = %q, want each version's", versions)
	}
	if n := unacknowledged("orders", "Dangerous"); n != 1 {
		t.Errorf("%v changes count for the alert, want the new one", n)
	}
	f.look(t)
	if versions := eventVersions(f.recorded); !slices.Equal(versions, want) {
		t.Errorf("events after another look = %q, want no more", versions)
	}
	if kept := f.kept(t); !slices.Equal(kept, []string{"Value 2 Dangerous by user_3", "Value 3 Dangerous"}) {
		t.Errorf("kept = %q", kept)
	}
	if _, ok := f.orders(t).Annotations[v1alpha1.SchemaAcknowledgementsAnnotation]; ok {
		t.Error("the annotation stays after the next look")
	}
}

// The history goes, and stops alerting, once no source writes the topic:
// the last is being deleted, or left it.
func TestTopicSchemasGoWithTheLastSource(t *testing.T) {
	for name, leave := range map[string]func(*testing.T, *topicFixture){
		"deleted": func(t *testing.T, f *topicFixture) {
			if err := f.Delete(t.Context(), customSourceOf("shop", "orders")); err != nil {
				t.Fatal(err)
			}
		},
		"left": func(t *testing.T, f *topicFixture) {
			var source v1alpha1.CustomSource
			if err := f.Get(t.Context(), client.ObjectKeyFromObject(customSourceOf("shop")), &source); err != nil {
				t.Fatal(err)
			}
			source.Spec.Topics = []string{"payments"}
			if err := f.Update(t.Context(), &source); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := followOrders(t, customSourceOf("shop", "orders"), topicSchemasOf("orders"))
			f.registry.registerOrder(decimalPrice(2))
			f.reconcile(t)
			f.registry.registerOrder(decimalPrice(4))
			f.look(t)
			leave(t, f)
			if result := f.reconcile(t); result.RequeueAfter != 0 {
				t.Errorf("looks again after %v, want never", result.RequeueAfter)
			}
			if err := f.Get(t.Context(), client.ObjectKeyFromObject(topicSchemasOf("orders")), &v1alpha1.TopicSchemas{}); !apierrors.IsNotFound(err) {
				t.Errorf("the history is still there: %v", err)
			}
			if n := testutil.CollectAndCount(schemaChangesUnacknowledged); n != 0 {
				t.Errorf("%d series are left, want none", n)
			}
		})
	}
}

// A history that is gone without its controller, as with its namespace,
// takes its series with it, and no other's.
func TestGoneTopicSchemasStopCounting(t *testing.T) {
	f := followOrders(t, customSourceOf("shop", "refunds"), topicSchemasOf("refunds"))
	dangerous := []v1alpha1.SchemaChange{{Severity: "Dangerous"}}
	elsewhere := topicSchemasOf("orders")
	elsewhere.Namespace = "customer-other"
	for _, schemas := range []*v1alpha1.TopicSchemas{topicSchemasOf("orders"), topicSchemasOf("refunds"), elsewhere} {
		recordTopicSchemaChanges(schemas, dangerous)
	}
	recordSchemaChanges(newSource(), []v1alpha1.TableStatus{{Schema: "public", Name: "orders", SchemaHistory: v1alpha1.SchemaHistory{SchemaChanges: dangerous}}})
	f.reconcile(t)
	if n := testutil.CollectAndCount(schemaChangesUnacknowledged); n != 3 {
		t.Errorf("%d series, want 3: only the gone topic's went", n)
	}
	if n := unacknowledged("orders", "Dangerous"); n != 0 {
		t.Errorf("the gone topic still counts %v changes", n)
	}
}

// The registry failing records nothing, and the next look goes on from
// where the last one got.
func TestTopicSchemasWhileTheRegistryFails(t *testing.T) {
	f := followOrders(t, customSourceOf("shop", "orders"), topicSchemasOf("orders"))
	f.registry.err = errors.New("connection refused")
	f.reconcile(t)
	if versions := f.orders(t).Status.SchemaVersions; versions != nil {
		t.Errorf("took %+v as the baseline from a registry that does not answer", versions)
	}
	f.registry.err = nil
	f.registry.registerOrder(decimalPrice(2))
	f.look(t)
	f.registry.registerOrder(decimalPrice(4))
	f.registry.registerOrder(decimalPrice(6))
	f.registry.unreadable = map[string]bool{"orders-value#3": true}
	f.look(t)
	if got, want := f.kept(t), []string{"Value 2 Dangerous"}; !slices.Equal(got, want) {
		t.Errorf("kept %q, want %q", got, want)
	}
	f.registry.unreadable = nil
	f.look(t)
	if got, want := f.kept(t), []string{"Value 2 Dangerous", "Value 3 Dangerous"}; !slices.Equal(got, want) {
		t.Errorf("kept %q, want %q", got, want)
	}
}

// A value or key that is no record, which the rules let a topic have, is
// skipped, without holding back the other.
func TestTopicSchemasSkipWhatIsNoRecord(t *testing.T) {
	f := followOrders(t, customSourceOf("shop", "orders"), topicSchemasOf("orders"))
	f.registry.register("orders-value", `"string"`)
	f.registry.register("orders-key", `{"type":"record","name":"Key","fields":[{"name":"id","type":"int"}]}`)
	f.reconcile(t)
	f.registry.register("orders-value", `"bytes"`)
	f.registry.register("orders-key", `{"type":"record","name":"Key","fields":[{"name":"id","type":"long"}]}`)
	f.look(t)
	if got, want := f.kept(t), []string{"Key 2 Dangerous"}; !slices.Equal(got, want) {
		t.Errorf("kept %q, want %q", got, want)
	}
	if versions := f.orders(t).Status.SchemaVersions; versions.Value != 2 {
		t.Errorf("the value is at version %d, want 2, past the one that is no record", versions.Value)
	}
	if got := f.recorded.messages(); len(got) != 1 || !strings.HasPrefix(got[0], "The key of topic orders changed: field id went from int to long.") {
		t.Errorf("events %q, want the key's", got)
	}
}

// Names as long as a program likes keep within what the status may hold.
func TestTopicSchemasBoundLongNames(t *testing.T) {
	f := followOrders(t, customSourceOf("shop", "orders"), topicSchemasOf("orders"))
	wide := func(prefix string) []string {
		fields := make([]string, 40)
		for i := range fields {
			fields[i] = fmt.Sprintf(`{"name":"%s%d_%s","type":"string"}`, prefix, i, strings.Repeat("n", 10_000))
		}
		return fields
	}
	f.registry.registerOrder(wide("a")...)
	f.reconcile(t)
	for i := range maxSchemaChanges {
		f.registry.registerOrder(wide(string(rune('b' + i)))...)
	}
	f.look(t)
	if got := f.kept(t); len(got) != maxSchemaChanges {
		t.Errorf("kept %d changes, want all %d within the budget", len(got), maxSchemaChanges)
	}
	encoded, err := json.Marshal(f.orders(t).Status)
	if err != nil || len(encoded) > maxSchemaChangeBytes {
		t.Errorf("the status takes %d bytes, %v; want at most %d", len(encoded), err, maxSchemaChangeBytes)
	}
	for _, e := range f.recorded.events {
		if len(e.Message) > 10_000 {
			t.Errorf("an event's message takes %d bytes", len(e.Message))
		}
	}
}

// A version the registry no longer has, as after an operator deleted it,
// holds back none after it: the next compares with the one before.
func TestTopicSchemasPassADeletedVersion(t *testing.T) {
	f := followOrders(t, customSourceOf("shop", "orders"), topicSchemasOf("orders"))
	f.registry.registerOrder(decimalPrice(2))
	f.registry.registerOrder(decimalPrice(2), stringField("status"))
	f.reconcile(t)
	f.registry.registerOrder(decimalPrice(4))
	f.registry.registerOrder(decimalPrice(6))
	f.registry.deleted = map[string]bool{"orders-value#2": true}
	f.look(t)
	if got, want := f.kept(t), []string{"Value 3 Dangerous", "Value 4 Dangerous"}; !slices.Equal(got, want) {
		t.Errorf("kept %q, want %q", got, want)
	}
	if got := f.recorded.messages(); len(got) != 2 || !strings.Contains(got[0], "price went from decimal(12,2) to decimal(12,4)") {
		t.Errorf("events %q, want version 3 compared with version 1", got)
	}
}

// The first of a customer's sources to write a topic makes its history, and
// makes it again when it went while a source came to write the topic.
func TestCustomSourceFollowsItsTopicsSchemas(t *testing.T) {
	r, c := newCustomSourceReconciler(t, &fakeTopics{topics: freshTopics}, &fakeSubjects{}, newCustomSource(), userSecret(testNow))
	reconcileCustomSource(t, r)
	topics := func() []string {
		var list v1alpha1.TopicSchemasList
		if err := c.List(t.Context(), &list, client.InNamespace(sourcesNamespaceName)); err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, schemas := range list.Items {
			if schemas.Name != v1alpha1.TopicSchemasName(schemas.Spec.Topic) {
				t.Errorf("topic %s's history is named %s", schemas.Spec.Topic, schemas.Name)
			}
			names = append(names, schemas.Spec.Topic)
		}
		slices.Sort(names)
		return names
	}
	if got := topics(); !slices.Equal(got, []string{"orders", "payments"}) {
		t.Fatalf("follows the schemas of %q, want its two topics'", got)
	}
	gone := topicSchemasOf("orders")
	if err := c.Delete(t.Context(), gone); err != nil {
		t.Fatal(err)
	}
	if requests := r.sourcesOf(t.Context(), gone); len(requests) != 1 || requests[0].Name != "shop" {
		t.Errorf("a gone history reconciles %v, want the source that writes its topic", requests)
	}
	reconcileCustomSource(t, r)
	if got := topics(); !slices.Equal(got, []string{"orders", "payments"}) {
		t.Errorf("follows the schemas of %q once one went, want both again", got)
	}
}

// A history's topic can't change, and its status takes every kind of change
// the classifier finds.
func TestTopicSchemasValidation(t *testing.T) {
	requireEnv(t)
	c, err := client.New(testEnv, client.Options{Scheme: testScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	schemas := topicSchemasOf("Shop.Orders")
	schemas.Namespace, schemas.UID = sourcesNamespace(t, c), ""
	if err := c.Create(t.Context(), schemas); err != nil {
		t.Fatal(err)
	}
	change := v1alpha1.SchemaChange{At: metav1.NewTime(testNow), Part: v1alpha1.SchemaPartValue, Version: 2, Severity: "Dangerous", Message: "m"}
	for _, kind := range []schemachange.Kind{
		schemachange.ColumnAdded, schemachange.ColumnDropped, schemachange.ColumnRenamed, schemachange.TypeChanged, schemachange.NullAllowed,
		schemachange.NullForbidden, schemachange.PrecisionChanged, schemachange.ScaleChanged, schemachange.DefaultChanged, schemachange.ValuesChanged,
	} {
		change.Columns = append(change.Columns, v1alpha1.ColumnChange{Column: "price", Kind: string(kind), Severity: "Dangerous"})
	}
	schemas.Status.SchemaHistory = v1alpha1.SchemaHistory{SchemaVersions: &v1alpha1.SchemaVersions{Value: 2}, SchemaChanges: []v1alpha1.SchemaChange{change}}
	if err := c.Status().Update(t.Context(), schemas); err != nil {
		t.Errorf("Status().Update() = %v", err)
	}
	schemas.Spec.Topic = "Shop.Returns"
	if err := c.Update(t.Context(), schemas); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "the topic cannot change") {
		t.Errorf("Update() of the topic = %v, want it refused", err)
	}
}
