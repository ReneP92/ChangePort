package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/events"
)

// fakeRegistry holds subjects' versions, as Apicurio's converter registers
// a table's: the envelope under <topic>-value, which refers to the row
// record, a subject of its own, and the key under <topic>-key.
type fakeRegistry struct {
	subjects map[string][]RegisteredSchema
	err      error
	// unreadable are versions, as subject#version, the registry fails to
	// return.
	unreadable map[string]bool
	// hangs makes the registry answer only once the request is given up.
	hangs bool
	calls int
	ids   int
}

func (f *fakeRegistry) Versions(ctx context.Context, _ *v1alpha1.PostgresSource, subject string) ([]int, error) {
	f.calls++
	if f.hangs {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if f.err != nil {
		return nil, f.err
	}
	var versions []int
	for i := range f.subjects[subject] {
		versions = append(versions, i+1)
	}
	return versions, nil
}

func (f *fakeRegistry) Schema(_ context.Context, _ *v1alpha1.PostgresSource, subject string, version int) (RegisteredSchema, error) {
	f.calls++
	if f.err != nil {
		return RegisteredSchema{}, f.err
	}
	if f.unreadable[fmt.Sprintf("%s#%d", subject, version)] {
		return RegisteredSchema{}, errors.New("timeout")
	}
	versions := f.subjects[subject]
	if version < 1 || version > len(versions) {
		return RegisteredSchema{}, fmt.Errorf("no version %d of %s", version, subject)
	}
	return versions[version-1], nil
}

func (f *fakeRegistry) register(subject, schema string, references ...SchemaReference) int {
	if f.subjects == nil {
		f.subjects = map[string][]RegisteredSchema{}
	}
	f.ids++
	f.subjects[subject] = append(f.subjects[subject], RegisteredSchema{ID: f.ids, Schema: schema, References: references})
	return len(f.subjects[subject])
}

// registerRow registers a version of table orders' row record, with columns
// besides id, and of the envelope that refers to it.
func (f *fakeRegistry) registerRow(columns string) {
	row := f.register("app.public.orders.Value", `{"type":"record","name":"Value","namespace":"app.public.orders","fields":[{"name":"id","type":"long"}`+columns+`]}`)
	f.registerEnvelope(row)
}

// registerEnvelope registers a version of table orders' envelope that
// refers to a version of its row record, as when Debezium's own records
// change.
func (f *fakeRegistry) registerEnvelope(row int) {
	f.register("app.public.orders-value", `{"type":"record","name":"Envelope","namespace":"app.public.orders","fields":[]}`,
		SchemaReference{Name: "io.debezium.connector.postgresql.Source", Subject: "io.debezium.connector.postgresql.Source", Version: 1},
		SchemaReference{Name: "app.public.orders.Value", Subject: "app.public.orders.Value", Version: row})
}

func (f *fakeRegistry) registerKey(columns string) {
	f.register("app.public.orders-key", `{"type":"record","name":"Key","namespace":"app.public.orders","fields":[{"name":"id","type":"long"}`+columns+`]}`)
}

// streamingWithSchemas is a streaming source whose tables' snapshots are
// done, with a registry and a recorder, and the time, which a test moves.
func streamingWithSchemas(t *testing.T, registry *fakeRegistry, options ...func(*fakeSlots)) (*PostgresSourceReconciler, client.Client, *recordedEvents, *time.Time) {
	t.Helper()
	source := handedOver()
	source.UID = "uid-1"
	source.Status.Tables = doneTables(source)
	database := &fakeSlots{}
	for _, option := range options {
		option(database)
	}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	recorded := &recordedEvents{}
	now := testNow
	r.Registry, r.Events, r.Now = registry, recorded, func() time.Time { return now }
	return r, c, recorded, &now
}

// lookAgain looks at the source a SlotInterval later, when its schemas are
// due again.
func lookAgain(t *testing.T, r *PostgresSourceReconciler, now *time.Time) {
	t.Helper()
	*now = now.Add(time.Minute)
	reconcileSource(t, r)
}

func ordersTable(t *testing.T, c client.Client) v1alpha1.TableStatus {
	t.Helper()
	got := getSource(t, c)
	i := slices.IndexFunc(got.Status.Tables, func(table v1alpha1.TableStatus) bool { return table.Name == "orders" })
	if i < 0 {
		t.Fatalf("no table orders: %+v", got.Status.Tables)
	}
	return got.Status.Tables[i]
}

// eventVersions are the parts and versions the events are of, such as
// Value-2, from their IDs: schema-<source UID>-<topic>-<part>-<version>-<schema ID>.
func eventVersions(recorded *recordedEvents) []string {
	var versions []string
	for _, e := range recorded.events {
		rest := strings.TrimPrefix(e.ID, "schema-uid-1-app.public.orders-")
		versions = append(versions, rest[:strings.LastIndex(rest, "-")])
	}
	return versions
}

func TestSchemaChangesTakeABaselineFirst(t *testing.T) {
	registry := &fakeRegistry{}
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	registry.registerRow(`,{"name":"qty","type":"long"}`)
	registry.registerKey("")
	r, c, recorded, _ := streamingWithSchemas(t, registry)

	reconcileSource(t, r)
	orders := ordersTable(t, c)
	if orders.SchemaVersions == nil || *orders.SchemaVersions != (v1alpha1.SchemaVersions{Value: 2, Key: 1}) || len(orders.SchemaChanges) > 0 {
		t.Errorf("orders = versions %+v, changes %+v; want versions 2 and 1 and no changes", orders.SchemaVersions, orders.SchemaChanges)
	}
	// The other table has no messages, so no versions yet.
	if lines := getSource(t, c).Status.Tables[1]; lines.SchemaVersions == nil || *lines.SchemaVersions != (v1alpha1.SchemaVersions{}) {
		t.Errorf("Order Lines' versions = %+v, want none yet", lines.SchemaVersions)
	}
	if len(recorded.events) > 0 {
		t.Errorf("events = %q, want none for a baseline", recorded.messages())
	}
}

func TestSchemaChangesAreRecorded(t *testing.T) {
	registry := &fakeRegistry{}
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	registry.registerKey("")
	r, c, recorded, now := streamingWithSchemas(t, registry)
	reconcileSource(t, r)

	// A breaking change shows on the timeline and in the status.
	registry.registerRow(`,{"name":"qty","type":"long"}`)
	lookAgain(t, r, now)
	message := "Table public.orders of source app changed: column qty went from int to long. Consumers still on the previous schema fail on new messages."
	want := events.Event{
		// The envelope's second version is the registry's fifth schema.
		ID: "schema-uid-1-app.public.orders-Value-2-5", Time: testNow.Add(time.Minute), Tenant: "acme", Kind: events.SchemaChanged, Message: message,
		Topic: "app.public.orders", Table: "public.orders", Source: "provisioner",
	}
	if len(recorded.events) != 1 || recorded.events[0] != want {
		t.Fatalf("events = %+v, want %+v", recorded.events, want)
	}
	orders := ordersTable(t, c)
	wantChange := v1alpha1.SchemaChange{
		At: metav1.NewTime(testNow.Add(time.Minute)), Part: v1alpha1.SchemaPartValue, Version: 2, Severity: "Breaking", Message: message,
		Columns: []v1alpha1.ColumnChange{{Column: "qty", Kind: "TypeChanged", From: "int", To: "long", Severity: "Breaking"}},
	}
	if len(orders.SchemaChanges) != 1 || !orders.SchemaChanges[0].At.Equal(&wantChange.At) {
		t.Fatalf("changes = %+v, want %+v", orders.SchemaChanges, wantChange)
	}
	orders.SchemaChanges[0].At = wantChange.At
	if fmt.Sprint(orders.SchemaChanges[0]) != fmt.Sprint(wantChange) {
		t.Errorf("change = %+v, want %+v", orders.SchemaChanges[0], wantChange)
	}

	// A safe change shows on the timeline only.
	registry.registerRow(`,{"name":"qty","type":"long"},{"name":"note","type":["null","string"],"default":null}`)
	lookAgain(t, r, now)
	if len(recorded.events) != 2 || recorded.events[1].Message != "Table public.orders of source app changed: column note was added. Consumers on either schema read every message." {
		t.Errorf("events = %q", recorded.messages())
	}
	if orders := ordersTable(t, c); len(orders.SchemaChanges) != 1 || *orders.SchemaVersions != (v1alpha1.SchemaVersions{Value: 3, Key: 1}) {
		t.Errorf("orders = versions %+v, changes %+v", orders.SchemaVersions, orders.SchemaChanges)
	}

	// A new envelope that only Debezium's own records changed is no change.
	registry.registerEnvelope(3)
	lookAgain(t, r, now)
	if len(recorded.events) != 2 || ordersTable(t, c).SchemaVersions.Value != 4 {
		t.Errorf("after a Debezium-only version: events %q, versions %+v", recorded.messages(), ordersTable(t, c).SchemaVersions)
	}

	// A new key is dangerous.
	registry.registerKey(`,{"name":"code","type":"string"}`)
	lookAgain(t, r, now)
	orders = ordersTable(t, c)
	if last := orders.SchemaChanges[len(orders.SchemaChanges)-1]; last.Part != v1alpha1.SchemaPartKey || last.Version != 2 || last.Severity != "Dangerous" ||
		eventVersions(recorded)[2] != "Key-2" ||
		recorded.events[2].Message != "The key of table public.orders of source app changed: column code joined the key. "+
			"Each row's changes now go under a new key: consumers that follow rows by key see a row under both keys, and a compacted topic keeps both. "+
			"Consumers on the new schema fail on older messages, as when they read the topic from the start." {
		t.Errorf("after a new key: change %+v, events %q", last, recorded.messages())
	}

	// Versions registered between two looks each record their own event,
	// in order.
	registry.registerRow(`,{"name":"qty","type":"long"},{"name":"note","type":["null","string"],"default":null},{"name":"a","type":["null","string"],"default":null}`)
	registry.registerRow(`,{"name":"qty","type":"long"},{"name":"note","type":["null","string"],"default":null},{"name":"a","type":["null","string"],"default":null},{"name":"b","type":["null","string"],"default":null}`)
	lookAgain(t, r, now)
	if versions := eventVersions(recorded)[3:]; !slices.Equal(versions, []string{"Value-5", "Value-6"}) {
		t.Errorf("events of two versions = %q", versions)
	}
	// The console orders events of the same millisecond by ID.
	if first, second := recorded.events[3].Time, recorded.events[4].Time; second.Sub(first) != time.Millisecond {
		t.Errorf("the two versions' events are at %v and %v, want a millisecond apart", first, second)
	}
}

// A table looked at before its first message compares from its first
// version, which a table the controller first sees with versions takes as
// its baseline.
func TestSchemaChangesOfATableWithoutMessagesYet(t *testing.T) {
	registry := &fakeRegistry{}
	r, c, recorded, now := streamingWithSchemas(t, registry)
	reconcileSource(t, r)
	if v := ordersTable(t, c).SchemaVersions; v == nil || *v != (v1alpha1.SchemaVersions{}) {
		t.Fatalf("versions = %+v, want none yet", v)
	}

	registry.registerRow(`,{"name":"qty","type":"int"}`)
	registry.registerRow(`,{"name":"qty","type":"long"}`)
	registry.registerKey("")
	lookAgain(t, r, now)
	if versions := eventVersions(recorded); !slices.Equal(versions, []string{"Value-2"}) {
		t.Errorf("events = %q, want the second version's", versions)
	}
}

func TestSchemaChangesWhileTheRegistryFails(t *testing.T) {
	registry := &fakeRegistry{}
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	r, c, recorded, now := streamingWithSchemas(t, registry)
	reconcileSource(t, r)

	registry.registerRow(`,{"name":"qty","type":"long"}`)
	registry.err = errors.New("connection refused")
	lookAgain(t, r, now)
	got := getSource(t, c)
	if got.Status.Phase != v1alpha1.PhaseStreaming || ordersTable(t, c).SchemaVersions.Value != 1 || len(recorded.events) > 0 {
		t.Errorf("while the registry fails: phase %s, versions %+v, events %q", got.Status.Phase, ordersTable(t, c).SchemaVersions, recorded.messages())
	}

	registry.err = nil
	lookAgain(t, r, now)
	if len(recorded.events) != 1 {
		t.Errorf("once the registry answers: events %q", recorded.messages())
	}
}

// A version the registry fails to return holds back those after it, rather
// than being skipped.
func TestSchemaChangesKeepTheirPlaceWhenAVersionFails(t *testing.T) {
	registry := &fakeRegistry{}
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	r, c, recorded, now := streamingWithSchemas(t, registry)
	reconcileSource(t, r)

	registry.registerRow(`,{"name":"qty","type":"long"}`)
	registry.registerRow(`,{"name":"qty","type":"string"}`)
	registry.unreadable = map[string]bool{"app.public.orders.Value#3": true}
	lookAgain(t, r, now)
	if versions := eventVersions(recorded); !slices.Equal(versions, []string{"Value-2"}) || ordersTable(t, c).SchemaVersions.Value != 2 {
		t.Fatalf("while version 3 fails: events %q, versions %+v", versions, ordersTable(t, c).SchemaVersions)
	}
	registry.unreadable = nil
	lookAgain(t, r, now)
	if versions := eventVersions(recorded); !slices.Equal(versions, []string{"Value-2", "Value-3"}) {
		t.Errorf("once it reads: events %q", versions)
	}
}

// An event waits for the status that records its version, so a status
// update that fails records none, and the next look records it once.
func TestSchemaChangeEventFollowsItsStatus(t *testing.T) {
	registry := &fakeRegistry{}
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	r, _, recorded, now := streamingWithSchemas(t, registry)
	reconcileSource(t, r)
	registry.registerRow(`,{"name":"qty","type":"long"}`)

	failing := true
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if failing {
				failing = false
				return apierrors.NewConflict(schema.GroupResource{Resource: "postgressources"}, obj.GetName(), errors.New("changed"))
			}
			return c.SubResource(subResource).Update(ctx, obj, opts...)
		},
	})
	lookAgain(t, r, now)
	if len(recorded.events) > 0 {
		t.Fatalf("events after a failed status update = %q", recorded.messages())
	}
	reconcileSource(t, r)
	if versions := eventVersions(recorded); !slices.Equal(versions, []string{"Value-2"}) {
		t.Errorf("events = %q", versions)
	}
}

func TestSchemaChangesKeepTheNewestTen(t *testing.T) {
	registry := &fakeRegistry{}
	for range 10 {
		registry.registerRow(`,{"name":"qty","type":"int"}`)
	}
	r, c, _, now := streamingWithSchemas(t, registry)
	reconcileSource(t, r)
	source := getSource(t, c)
	for version := range 10 {
		source.Status.Tables[0].SchemaChanges = append(source.Status.Tables[0].SchemaChanges, v1alpha1.SchemaChange{
			At: metav1.NewTime(testNow), Part: v1alpha1.SchemaPartValue, Version: version + 1, Severity: "Caution", Message: "m",
			Columns: []v1alpha1.ColumnChange{{Column: "c", Kind: "NullAllowed", Severity: "Caution"}},
		})
	}
	if err := c.Status().Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}

	registry.registerRow(`,{"name":"qty","type":"long"}`)
	lookAgain(t, r, now)
	changes := ordersTable(t, c).SchemaChanges
	if len(changes) != 10 || changes[0].Version != 2 || changes[9].Version != 11 {
		t.Errorf("changes' versions = %d of them, from %d to %d; want 10, from 2 to 11", len(changes), changes[0].Version, changes[len(changes)-1].Version)
	}
}

// Schemas are read with the slot, at most once a SlotInterval.
func TestSchemaChangesAreReadWithTheSlot(t *testing.T) {
	registry := &fakeRegistry{}
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	r, _, _, now := streamingWithSchemas(t, registry, func(f *fakeSlots) { f.state = cdc.SlotState{Exists: true, Active: true} })
	reconcileSource(t, r)
	calls := registry.calls
	if calls == 0 {
		t.Fatal("the first look read no schemas")
	}
	*now = now.Add(30 * time.Second)
	reconcileSource(t, r)
	if registry.calls != calls {
		t.Errorf("the registry was read again after 30 seconds")
	}
	*now = now.Add(30 * time.Second)
	reconcileSource(t, r)
	if registry.calls == calls {
		t.Errorf("the registry was not read again after a minute")
	}
}

// A registry that can't be reached ends the look at its first error, and
// one that hangs at its deadline, rather than holding a worker for each of
// the source's tables.
func TestSchemaChangesGiveUpOnTheRegistry(t *testing.T) {
	registry := &fakeRegistry{err: errors.New("connection refused")}
	r, _, _, _ := streamingWithSchemas(t, registry)
	reconcileSource(t, r)
	if registry.calls != 1 {
		t.Errorf("an unreachable registry was asked %d times, want once", registry.calls)
	}

	registry = &fakeRegistry{hangs: true}
	r, c, _, _ := streamingWithSchemas(t, registry)
	r.SchemaTimeout = 50 * time.Millisecond
	started := time.Now()
	reconcileSource(t, r)
	if took := time.Since(started); took > time.Second || registry.calls != 1 {
		t.Errorf("a hanging registry took %v and %d calls, want its deadline and one", took, registry.calls)
	}
	if got := getSource(t, c); got.Status.Phase != v1alpha1.PhaseStreaming {
		t.Errorf("phase = %s", got.Status.Phase)
	}
}

// Schemas have their own interval, so a slot that can't be read doesn't
// have them read on every pass.
func TestSchemaChangesKeepTheirIntervalWithoutTheSlot(t *testing.T) {
	registry := &fakeRegistry{}
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	r, _, _, now := streamingWithSchemas(t, registry, func(f *fakeSlots) { f.err = errors.New("the database is down") })
	reconcileSource(t, r)
	calls := registry.calls
	reconcileSource(t, r)
	if registry.calls != calls {
		t.Errorf("the registry was read again at once, as the slot could not be read")
	}
	*now = now.Add(time.Minute)
	reconcileSource(t, r)
	if registry.calls == calls {
		t.Errorf("the registry was not read again after a minute")
	}
}

// A version that can't be classified, such as one that doesn't parse, is
// skipped, rather than holding back its table's later ones for good.
func TestSchemaChangesSkipAVersionThatCannotBeClassified(t *testing.T) {
	registry := &fakeRegistry{}
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	r, c, recorded, now := streamingWithSchemas(t, registry)
	reconcileSource(t, r)

	broken := registry.register("app.public.orders.Value", `{"type":"record","name":"Value","fields":[{"name":"id","type":"no.such.Type"}]}`)
	registry.registerEnvelope(broken)
	registry.registerRow(`,{"name":"qty","type":"int"},{"name":"note","type":["null","string"],"default":null}`)
	registry.registerRow(`,{"name":"qty","type":"long"},{"name":"note","type":["null","string"],"default":null}`)
	*now = now.Add(time.Minute)
	reconcileSource(t, r)
	if versions := eventVersions(recorded); !slices.Equal(versions, []string{"Value-4"}) || ordersTable(t, c).SchemaVersions.Value != 4 {
		t.Errorf("events %q, versions %+v; want version 4's, after the broken one", versions, ordersTable(t, c).SchemaVersions)
	}
}

// A subject made anew, as when the topic was deleted and its table synced
// again, compares from its first version, and its events don't take the
// IDs of the old subject's.
func TestSchemaChangesOfASubjectMadeAnew(t *testing.T) {
	registry := &fakeRegistry{}
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	registry.registerRow(`,{"name":"qty","type":"long"}`)
	registry.registerRow(`,{"name":"qty","type":"string"}`)
	r, c, recorded, now := streamingWithSchemas(t, registry)
	reconcileSource(t, r)

	delete(registry.subjects, "app.public.orders-value")
	delete(registry.subjects, "app.public.orders.Value")
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	registry.registerRow(`,{"name":"qty","type":"long"}`)
	*now = now.Add(time.Minute)
	reconcileSource(t, r)
	if versions := eventVersions(recorded); !slices.Equal(versions, []string{"Value-2"}) || ordersTable(t, c).SchemaVersions.Value != 2 {
		t.Fatalf("events %q, versions %+v", versions, ordersTable(t, c).SchemaVersions)
	}
	if id := recorded.events[0].ID; id == "schema-uid-1-app.public.orders-Value-2-4" {
		t.Errorf("the new subject's event took the ID of the old subject's second version, %s", id)
	}
}

// A row record that refers to a named type in a subject of its own, as
// Apicurio registers Debezium's Point, is read with it.
func TestSchemaChangesOfARowRecordWithReferences(t *testing.T) {
	registry := &fakeRegistry{}
	point := registry.register("io.debezium.data.geometry.Point",
		`{"type":"record","name":"Point","namespace":"io.debezium.data.geometry","fields":[{"name":"x","type":"double"},{"name":"y","type":"double"}]}`)
	refersToPoint := SchemaReference{Name: "io.debezium.data.geometry.Point", Subject: "io.debezium.data.geometry.Point", Version: point}
	registerRow := func(columns string) {
		row := registry.register("app.public.orders.Value",
			`{"type":"record","name":"Value","namespace":"app.public.orders","fields":[{"name":"id","type":"long"}`+columns+`]}`, refersToPoint)
		registry.registerEnvelope(row)
	}
	registerRow(`,{"name":"at","type":["null","io.debezium.data.geometry.Point"],"default":null}`)
	r, _, recorded, now := streamingWithSchemas(t, registry)
	reconcileSource(t, r)

	registerRow(`,{"name":"at","type":["null","io.debezium.data.geometry.Point"],"default":null},{"name":"note","type":["null","string"],"default":null}`)
	lookAgain(t, r, now)
	if len(recorded.events) != 1 || !strings.Contains(recorded.events[0].Message, "column note was added") {
		t.Errorf("events = %q", recorded.messages())
	}
}

// The schema changes a source keeps stay within a budget, the oldest
// dropped first, as its status must fit in one Kubernetes object.
func TestSchemaChangesKeepWithinTheirBudget(t *testing.T) {
	registry := &fakeRegistry{}
	registry.registerRow(`,{"name":"qty","type":"int"}`)
	r, c, _, now := streamingWithSchemas(t, registry)
	reconcileSource(t, r)
	source := getSource(t, c)
	for i := range source.Status.Tables {
		for version := range maxSchemaChanges {
			source.Status.Tables[i].SchemaChanges = append(source.Status.Tables[i].SchemaChanges, v1alpha1.SchemaChange{
				At: metav1.NewTime(testNow.Add(time.Duration(version) * time.Second)), Part: v1alpha1.SchemaPartValue, Version: version + 1,
				Severity: "Caution", Message: strings.Repeat("m", 20<<10),
				Columns: []v1alpha1.ColumnChange{{Column: "c", Kind: "NullAllowed", Severity: "Caution"}},
			})
		}
	}
	if err := c.Status().Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}

	registry.registerRow(`,{"name":"qty","type":"long"}`)
	*now = now.Add(time.Minute)
	reconcileSource(t, r)
	got := getSource(t, c)
	size := 0
	for _, table := range got.Status.Tables {
		for _, change := range table.SchemaChanges {
			size += len(change.Message)
		}
	}
	orders := ordersTable(t, c)
	if size > maxSchemaChangeBytes || orders.SchemaChanges[len(orders.SchemaChanges)-1].Version != 2 || got.Status.Tables[1].SchemaChanges[0].Version == 1 {
		t.Errorf("the kept changes' messages take %d bytes, budget %d; orders' newest is version %d, Order Lines' oldest %d",
			size, maxSchemaChangeBytes, orders.SchemaChanges[len(orders.SchemaChanges)-1].Version, got.Status.Tables[1].SchemaChanges[0].Version)
	}
}
