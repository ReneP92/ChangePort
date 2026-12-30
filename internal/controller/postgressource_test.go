package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/provisioning"
)

// fakeSlots reports the slot and checks a test sets, and records what it
// was asked.
type fakeSlots struct {
	state   cdc.SlotState
	err     error
	dropErr error
	report  cdc.Report
	// reports are the reports of single tables, instead of report.
	reports map[string]cdc.Report
	tables  []cdc.TableInfo
	listErr error
	calls   []string
	// last is the connection of the last call.
	last cdc.Connection
}

// passing is the report of a database that passes the checks.
var passing = cdc.Report{Results: []cdc.Result{
	{Check: cdc.Tables, Status: cdc.Pass},
	{Check: cdc.ReadAccess, Status: cdc.Pass},
	{Check: cdc.Published, Status: cdc.Pass},
}}

func (f *fakeSlots) Check(_ context.Context, target cdc.Target) cdc.Report {
	tables := make([]string, len(target.Tables))
	for i, t := range target.Tables {
		tables[i] = t.String()
	}
	f.calls = append(f.calls, "check "+strings.Join(tables, ","))
	if report, ok := f.reports[strings.Join(tables, ",")]; ok {
		return report
	}
	return f.report
}

// fakeSnapshots records signals and returns the notifications a test sets.
type fakeSnapshots struct {
	signals          [][]string
	notifications    []Notification
	signalErr        error
	notificationsErr error
	// onSignal, if set, runs as each signal is sent.
	onSignal func()
}

func (f *fakeSnapshots) Signal(_ context.Context, _ *v1alpha1.PostgresSource, _ cdc.Names, tables []cdc.Table) error {
	if f.onSignal != nil {
		f.onSignal()
	}
	if f.signalErr != nil {
		return f.signalErr
	}
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.String()
	}
	f.signals = append(f.signals, names)
	return nil
}

func (f *fakeSnapshots) Notifications(_ context.Context, _ *v1alpha1.PostgresSource, _ cdc.Names, from int64) ([]Notification, int64, error) {
	if f.notificationsErr != nil {
		return nil, from, f.notificationsErr
	}
	if from >= int64(len(f.notifications)) {
		return nil, from, nil
	}
	return f.notifications[from:], int64(len(f.notifications)), nil
}

func (f *fakeSlots) Slot(_ context.Context, connection cdc.Connection, slot string) (cdc.SlotState, error) {
	f.calls = append(f.calls, "read "+slot)
	f.last = connection
	return f.state, f.err
}

func (f *fakeSlots) DropSlot(_ context.Context, connection cdc.Connection, slot string) (bool, error) {
	f.calls = append(f.calls, "drop "+slot)
	f.last = connection
	return true, f.dropErr
}

func (f *fakeSlots) ListTables(_ context.Context, connection cdc.Connection) ([]cdc.TableInfo, error) {
	f.calls = append(f.calls, "list tables")
	f.last = connection
	return f.tables, f.listErr
}

const sourcesNamespaceName = "customer-acme"

func newSource() *v1alpha1.PostgresSource {
	source := validSource(sourcesNamespaceName, "app")
	source.Generation = 1
	source.Spec.Connection.Port = 5432
	source.Spec.Connection.TLS = v1alpha1.PostgresTLS{Mode: v1alpha1.TLSVerifyFull, CA: "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"}
	source.Spec.State = v1alpha1.StateRunning
	return source
}

func passwordSecret(name, password string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespaceName, Name: name},
		Type:       v1alpha1.PostgresPasswordSecretType,
		Data:       map[string][]byte{v1alpha1.PostgresPasswordKey: []byte(password)},
	}
}

// connectorWith is the source's KafkaConnector as Strimzi reports it.
func connectorWith(connectorState string, tasks ...map[string]any) *unstructured.Unstructured {
	connector := &unstructured.Unstructured{}
	connector.SetGroupVersionKind(kafkaConnectorGVK)
	connector.SetNamespace(sourcesNamespaceName)
	connector.SetName("app-x1y2z3")
	taskList := make([]any, len(tasks))
	for i, task := range tasks {
		taskList[i] = task
	}
	connector.Object["status"] = map[string]any{"connectorStatus": map[string]any{
		"connector": map[string]any{"state": connectorState}, "tasks": taskList,
	}}
	return connector
}

var testNow = time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)

func newSourceReconciler(t *testing.T, slots *fakeSlots, objects ...client.Object) (*PostgresSourceReconciler, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(&v1alpha1.PostgresSource{}).Build()
	return &PostgresSourceReconciler{
		Client: c, Database: slots, Snapshots: &fakeSnapshots{}, PollInterval: pollInterval, SlotInterval: time.Minute, SchemaInterval: time.Minute,
		Now: func() time.Time { return testNow },
	}, c
}

func reconcileSource(t *testing.T, r *PostgresSourceReconciler) ctrl.Result {
	t.Helper()
	result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: sourcesNamespaceName, Name: "app"}})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func getSource(t *testing.T, c client.Client) *v1alpha1.PostgresSource {
	t.Helper()
	var source v1alpha1.PostgresSource
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "app"}, &source); err != nil {
		t.Fatal(err)
	}
	return &source
}

func sourceReady(t *testing.T, source *v1alpha1.PostgresSource) metav1.Condition {
	t.Helper()
	condition := meta.FindStatusCondition(source.Status.Conditions, v1alpha1.ConditionReady)
	if condition == nil {
		t.Fatalf("no Ready condition: %+v", source.Status)
	}
	return *condition
}

func credentials(t *testing.T, c client.Client) map[string]string {
	t.Helper()
	var secret corev1.Secret
	err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: provisioning.ConnectSourcesSecret}, &secret)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	data := map[string]string{}
	for key, value := range secret.Data {
		data[key] = string(value)
	}
	return data
}

func TestSourceWaitsForItsPassword(t *testing.T) {
	r, c := newSourceReconciler(t, &fakeSlots{}, newSource())
	if result := reconcileSource(t, r); result.RequeueAfter != pollInterval {
		t.Errorf("requeue after %v, want %v", result.RequeueAfter, pollInterval)
	}
	source := getSource(t, c)
	ready := sourceReady(t, source)
	if source.Status.Phase != v1alpha1.PhasePending || ready.Reason != v1alpha1.SourceReasonWaitingForPassword || ready.Message != "Waiting for the password Secret postgres-password-app-1." {
		t.Errorf("status = %s, %s %q", source.Status.Phase, ready.Reason, ready.Message)
	}
	if !strings.Contains(strings.Join(source.Finalizers, ","), v1alpha1.SourceFinalizer) {
		t.Error("the source has no finalizer")
	}

	// A Secret of another type, which the console never writes, is left
	// alone.
	other := passwordSecret("postgres-password-app-1", "s3cret")
	other.Type = corev1.SecretTypeOpaque
	r, c = newSourceReconciler(t, &fakeSlots{}, newSource(), other)
	reconcileSource(t, r)
	if credentials(t, c) != nil || getSource(t, c).Status.PasswordSecret != "" {
		t.Error("an Opaque Secret was handed over")
	}
}

func TestSourceHandsItsPasswordOver(t *testing.T) {
	r, c := newSourceReconciler(t, &fakeSlots{}, newSource(), passwordSecret("postgres-password-app-1", "s3cret"))
	reconcileSource(t, r)
	got := credentials(t, c)
	if got["app"] != "s3cret" || !strings.HasPrefix(got["app.ca"], "-----BEGIN CERTIFICATE-----") {
		t.Errorf("the Connect worker's credentials = %v", got)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "postgres-password-app-1"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Errorf("the console's password Secret: %v, want deleted", err)
	}
	source := getSource(t, c)
	if source.Status.PasswordSecret != "postgres-password-app-1" || sourceReady(t, source).Reason != v1alpha1.SourceReasonStarting {
		t.Errorf("status = %+v", source.Status)
	}

	// A new password replaces the old; dropping the CA removes it.
	source.Spec.Connection.PasswordSecret = "postgres-password-app-2"
	source.Spec.Connection.TLS.CA = ""
	if err := c.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(t.Context(), passwordSecret("postgres-password-app-2", "n3w")); err != nil {
		t.Fatal(err)
	}
	reconcileSource(t, r)
	if got := credentials(t, c); got["app"] != "n3w" || got["app.ca"] != "" {
		t.Errorf("after a new password, the credentials = %v", got)
	}
	if got := getSource(t, c).Status.PasswordSecret; got != "postgres-password-app-2" {
		t.Errorf("password Secret = %q", got)
	}
}

func handedOver() *v1alpha1.PostgresSource {
	source := newSource()
	source.Finalizers = []string{v1alpha1.SourceFinalizer}
	source.Status.PasswordSecret = "postgres-password-app-1"
	return source
}

func sourcesSecret() *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespaceName, Name: provisioning.ConnectSourcesSecret},
		Data:       map[string][]byte{"app": []byte("s3cret"), "app.ca": []byte("CA"), "billing": []byte("other")},
	}
}

func TestSourceReportsItsConnector(t *testing.T) {
	running := map[string]any{"id": int64(0), "state": "RUNNING"}
	for _, test := range []struct {
		name      string
		state     string
		connector *unstructured.Unstructured
		phase     string
		reason    string
		message   string
	}{
		{"streaming", v1alpha1.StateRunning, connectorWith("RUNNING", running), v1alpha1.PhaseStreaming, v1alpha1.SourceReasonStreaming, "Changes stream from 2 tables."},
		{"a task starting", v1alpha1.StateRunning, connectorWith("RUNNING", map[string]any{"id": int64(0), "state": "UNASSIGNED"}), v1alpha1.PhasePending, v1alpha1.SourceReasonStarting, "The connector is starting."},
		{"a failed task", v1alpha1.StateRunning, connectorWith("RUNNING", map[string]any{
			"id": int64(0), "state": "FAILED",
			"trace": "org.apache.kafka.connect.errors.ConnectException: Error\n\tat x\nCaused by: org.postgresql.util.PSQLException: FATAL: password authentication failed for user \"changeport_app_x1y2z3\"",
		}), v1alpha1.PhaseFailed, v1alpha1.SourceReasonFailed, "The database refused the password of role changeport_app_x1y2z3. Run the SQL for a new password, and give it to Changeport."},
		{"stopped", v1alpha1.StateStopped, connectorWith("STOPPED"), v1alpha1.PhaseStopped, v1alpha1.SourceReasonStopped, "The source is stopped. Its slot keeps the database's WAL until it runs again."},
		{"stopping", v1alpha1.StateStopped, connectorWith("RUNNING", running), v1alpha1.PhaseStopped, v1alpha1.SourceReasonStopping, "The source is stopping."},
		{"no connector yet", v1alpha1.StateRunning, nil, v1alpha1.PhasePending, v1alpha1.SourceReasonStarting, "Waiting for Kafka Connect to start the connector."},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := handedOver()
			source.Spec.State = test.state
			// Every table's existing rows are copied already.
			source.Status.Tables = doneTables(source)
			objects := []client.Object{source, sourcesSecret()}
			if test.connector != nil {
				objects = append(objects, test.connector)
			}
			r, c := newSourceReconciler(t, &fakeSlots{}, objects...)
			result := reconcileSource(t, r)
			got := getSource(t, c)
			ready := sourceReady(t, got)
			if got.Status.Phase != test.phase || ready.Reason != test.reason || ready.Message != test.message {
				t.Errorf("status = %s, %s %q; want %s, %s %q", got.Status.Phase, ready.Reason, ready.Message, test.phase, test.reason, test.message)
			}
			if (ready.Status == metav1.ConditionTrue) != (test.phase == v1alpha1.PhaseStreaming) {
				t.Errorf("Ready = %s in phase %s", ready.Status, got.Status.Phase)
			}
			wantRequeue := pollInterval
			if test.phase == v1alpha1.PhaseStreaming || (test.phase == v1alpha1.PhaseStopped && test.reason != v1alpha1.SourceReasonStopping) {
				wantRequeue = time.Minute
			}
			if result.RequeueAfter != wantRequeue {
				t.Errorf("requeue after %v, want %v", result.RequeueAfter, wantRequeue)
			}
		})
	}
}

// A source whose slot confirms nothing new, though its connector runs, says
// since when it has not read its database, and its slot is looked at again
// sooner before it does.
func TestASourceThatStopsReadingSaysSinceWhen(t *testing.T) {
	slots := &fakeSlots{state: cdc.SlotState{Exists: true, Active: true, WALEnd: 100, Confirmed: 100}}
	r, c := newSourceReconciler(t, slots, handedOver(), sourcesSecret(), connectorWith("RUNNING", map[string]any{"id": int64(0), "state": "RUNNING"}))
	r.SlotInterval = 15 * time.Second
	now := testNow
	r.Now = func() time.Time { return now }
	look := func(after time.Duration, end, confirmed int64) ctrl.Result {
		now, slots.calls = testNow.Add(after), nil
		slots.state.WALEnd, slots.state.Confirmed = end, confirmed
		result := reconcileSource(t, r)
		if len(slots.calls) != 1 {
			t.Errorf("after %v, the slot was read %d times, want once", after, len(slots.calls))
		}
		return result
	}
	expect := func(after time.Duration, since *time.Time, seconds float64) {
		t.Helper()
		slot := getSource(t, c).Status.Slot
		if slot == nil || (slot.BehindSince == nil) != (since == nil) || since != nil && !slot.BehindSince.Time.Equal(*since) {
			t.Errorf("after %v, slot = %+v, want it behind since %v", after, slot, since)
		}
		if got := testutil.ToFloat64(sourceBehind.WithLabelValues("acme", "app")); got != seconds {
			t.Errorf("after %v, the source is %v seconds behind, want %v", after, got, seconds)
		}
	}
	look(0, 100, 100)
	expect(0, nil, 0)
	look(15*time.Second, 200, 100)
	expect(15*time.Second, nil, 0)
	if result := look(30*time.Second, 300, 100); result.RequeueAfter != recheckAfter {
		t.Errorf("with a position unconfirmed for 15 seconds, the source is looked at again after %v, want %v", result.RequeueAfter, recheckAfter)
	}
	expect(30*time.Second, nil, 0)
	look(35*time.Second, 300, 100)
	expect(35*time.Second, &testNow, 35)
	look(50*time.Second, 400, 390)
	expect(50*time.Second, nil, 0)
	forgetSourceMetrics(getSource(t, c))
	if n := testutil.CollectAndCount(sourceBehind); n != 0 {
		t.Errorf("a forgotten source keeps %d series of how far behind it is", n)
	}
}

// What waited in Kafka before a source caught up again lacks what it read
// since, so its status says when that was: after it was behind, and after its
// slot went unread for so long that nobody knew.
func TestASourceThatReadsAgainSaysSinceWhen(t *testing.T) {
	slots := &fakeSlots{state: cdc.SlotState{Exists: true, Active: true, WALEnd: 100, Confirmed: 100}}
	r, c := newSourceReconciler(t, slots, handedOver(), sourcesSecret(), connectorWith("RUNNING", map[string]any{"id": int64(0), "state": "RUNNING"}))
	r.SlotInterval = 15 * time.Second
	now := testNow
	r.Now = func() time.Time { return now }
	for _, step := range []struct {
		name           string
		after          time.Duration
		end, confirmed int64
		want           time.Duration
	}{
		{"first read", 0, 100, 100, 0},
		{"reading on", 15 * time.Second, 200, 200, 0},
		{"nothing confirmed for 15 seconds", 30 * time.Second, 300, 200, 0},
		{"behind", 60 * time.Second, 400, 200, -1},
		{"still behind", 75 * time.Second, 400, 200, -1},
		{"caught up", 90 * time.Second, 500, 500, 90 * time.Second},
		{"reading on since", 105 * time.Second, 600, 600, 90 * time.Second},
		{"read again after 45 seconds", 150 * time.Second, 700, 700, 90 * time.Second},
		{"read again after 46 seconds", 196 * time.Second, 800, 800, 196 * time.Second},
	} {
		now = testNow.Add(step.after)
		slots.state.WALEnd, slots.state.Confirmed = step.end, step.confirmed
		reconcileSource(t, r)
		slot := getSource(t, c).Status.Slot
		switch {
		case slot == nil:
			t.Fatalf("%s: no slot in the status", step.name)
		case step.want < 0:
			if slot.RecoveredAt != nil {
				t.Errorf("%s: recovered at %v, want no time", step.name, slot.RecoveredAt)
			}
		case slot.RecoveredAt == nil || !slot.RecoveredAt.Time.Equal(testNow.Add(step.want)):
			t.Errorf("%s: recovered at %v, want %v", step.name, slot.RecoveredAt, testNow.Add(step.want))
		}
	}
}

func TestSourceReadsItsSlot(t *testing.T) {
	safe := int64(900_000_000)
	slots := &fakeSlots{state: cdc.SlotState{Exists: true, Active: true, RetainedBytes: 123_456, WALStatus: "reserved", SafeWALSize: &safe}}
	r, c := newSourceReconciler(t, slots, handedOver(), sourcesSecret(), connectorWith("RUNNING", map[string]any{"id": int64(0), "state": "RUNNING"}))
	reconcileSource(t, r)
	slot := getSource(t, c).Status.Slot
	if slot == nil || !slot.Active || slot.RetainedWALBytes != 123_456 || slot.WALStatus != "reserved" || *slot.SafeWALSizeBytes != safe || !slot.CheckedAt.Time.Equal(testNow) {
		t.Errorf("slot = %+v", slot)
	}
	for name, test := range map[string]struct {
		gauge *prometheus.GaugeVec
		want  float64
	}{
		"retained WAL":    {retainedWAL, 123_456},
		"safe WAL":        {safeWAL, float64(safe)},
		"slot lost":       {slotLost, 0},
		"slot checked at": {slotChecked, float64(testNow.Unix())},
	} {
		if got := testutil.ToFloat64(test.gauge.WithLabelValues("acme", "app")); got != test.want {
			t.Errorf("%s metric = %v, want %v", name, got, test.want)
		}
	}
	phase := getSource(t, c).Status.Phase
	for _, p := range phases {
		want := 0.0
		if p == phase {
			want = 1
		}
		if got := testutil.ToFloat64(sourcePhase.WithLabelValues("acme", "app", p)); got != want {
			t.Errorf("phase %s = %v, want %v in phase %s", p, got, want, phase)
		}
	}
	want := cdc.Connection{
		Host: "app.abc123.us-east-1.rds.amazonaws.com", Port: 5432, Database: "app", User: "changeport_app_x1y2z3",
		Password: "s3cret", TLSMode: cdc.VerifyFull, CA: "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n",
	}
	if slots.last != want {
		t.Errorf("connection = %+v, want %+v", slots.last, want)
	}

	// Within the slot interval, the slot is not read again.
	slots.calls = nil
	reconcileSource(t, r)
	if len(slots.calls) != 0 {
		t.Errorf("read the slot again within a minute: %v", slots.calls)
	}
	// A database it cannot reach leaves the last reading, and when it was.
	r.Now = func() time.Time { return testNow.Add(2 * time.Minute) }
	slots.err = errors.New("cannot reach")
	reconcileSource(t, r)
	if got := getSource(t, c).Status.Slot; got == nil || got.RetainedWALBytes != 123_456 {
		t.Errorf("after a failed reading, slot = %+v", got)
	}
	if got := testutil.ToFloat64(slotChecked.WithLabelValues("acme", "app")); got != float64(testNow.Unix()) {
		t.Errorf("after a failed reading, checked at %v, want the last reading's time", got)
	}
	// So does one that started since, whose metrics are gone.
	behindSince := metav1.NewTime(testNow.Add(-time.Minute))
	source := getSource(t, c)
	source.Status.Slot.BehindSince = &behindSince
	if err := c.Status().Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	forgetSourceMetrics(source)
	reconcileSource(t, r)
	for name, test := range map[string]struct {
		gauge *prometheus.GaugeVec
		want  float64
	}{
		"retained WAL":    {retainedWAL, 123_456},
		"slot checked at": {slotChecked, float64(testNow.Unix())},
		"behind":          {sourceBehind, 60},
	} {
		if got := testutil.ToFloat64(test.gauge.WithLabelValues("acme", "app")); got != test.want {
			t.Errorf("after a restart and a failed reading, %s = %v, want the last reading's %v", name, got, test.want)
		}
	}

	// A lost slot says so; without max_slot_wal_keep_size, there is no
	// safe size.
	r.Now = func() time.Time { return testNow.Add(4 * time.Minute) }
	slots.err = nil
	slots.state = cdc.SlotState{Exists: true, RetainedBytes: 9_000_000_000, WALStatus: "lost"}
	reconcileSource(t, r)
	if got := testutil.ToFloat64(slotLost.WithLabelValues("acme", "app")); got != 1 {
		t.Errorf("slot lost metric = %v, want 1", got)
	}
	if n := testutil.CollectAndCount(safeWAL, "changeport_source_slot_safe_wal_bytes"); n != 0 {
		t.Errorf("%d safe WAL series without a limit, want none", n)
	}
}

func TestSourceListsItsTablesOnRequest(t *testing.T) {
	slots := &fakeSlots{
		state: cdc.SlotState{Exists: true, Active: true},
		tables: []cdc.TableInfo{
			{Table: cdc.Table{Schema: "public", Name: "orders"}, EstimatedRows: 1200, Readable: true, Keyed: true, RowSecurity: true},
			{Table: cdc.Table{Schema: "public", Name: "events"}, EstimatedRows: -1, Partitioned: true, Reason: "Its primary key has a timestamp column."},
		},
	}
	source := handedOver()
	r, c := newSourceReconciler(t, slots, source, sourcesSecret(), connectorWith("RUNNING", map[string]any{"id": int64(0), "state": "RUNNING"}))
	reconcileSource(t, r)
	if catalog := getSource(t, c).Status.Catalog; catalog != nil || slices.Contains(slots.calls, "list tables") {
		t.Fatalf("listed the tables unasked: %+v", catalog)
	}

	request := func(at string) {
		t.Helper()
		requested := getSource(t, c)
		requested.Annotations = map[string]string{v1alpha1.CatalogRequestAnnotation: at}
		if err := c.Update(t.Context(), requested); err != nil {
			t.Fatal(err)
		}
	}
	request("2026-10-30T12:00:00.1Z")
	reconcileSource(t, r)
	catalog := getSource(t, c).Status.Catalog
	if catalog == nil || catalog.RequestedAt != "2026-10-30T12:00:00.1Z" || !catalog.ListedAt.Time.Equal(testNow) || len(catalog.Tables) != 2 ||
		catalog.Tables[0] != (v1alpha1.CatalogTable{Schema: "public", Name: "orders", EstimatedRows: 1200, Readable: true, Keyed: true, RowSecurity: true}) ||
		!catalog.Tables[1].Partitioned || catalog.Tables[1].Keyed || catalog.Tables[1].Reason == "" || catalog.Message != "" {
		t.Fatalf("catalog = %+v", catalog)
	}
	if slots.last.Password != "s3cret" || slots.last.User != "changeport_app_x1y2z3" {
		t.Errorf("listed as %+v, want the source's role", slots.last)
	}
	// The same request is answered once.
	slots.calls = nil
	reconcileSource(t, r)
	if slices.Contains(slots.calls, "list tables") {
		t.Errorf("listed the tables twice for one request")
	}

	// A new request is answered anew; a database it cannot reach says so.
	slots.listErr = errors.New("the server db.example.com does not answer")
	request("2026-10-30T12:05:00Z")
	reconcileSource(t, r)
	if catalog := getSource(t, c).Status.Catalog; catalog == nil || catalog.RequestedAt != "2026-10-30T12:05:00Z" || len(catalog.Tables) != 0 ||
		catalog.Message != "The server db.example.com does not answer." {
		t.Errorf("catalog of an unreachable database = %+v", catalog)
	}

	// After a while, the catalog and its request are forgotten.
	r.Now = func() time.Time { return testNow.Add(catalogLifetime) }
	reconcileSource(t, r)
	forgotten := getSource(t, c)
	if forgotten.Status.Catalog != nil || forgotten.Annotations[v1alpha1.CatalogRequestAnnotation] != "" {
		t.Errorf("after %s, catalog %+v and annotations %v remain", catalogLifetime, forgotten.Status.Catalog, forgotten.Annotations)
	}
}

func TestSourceCatalogIsCapped(t *testing.T) {
	slots := &fakeSlots{state: cdc.SlotState{Exists: true}}
	for i := range v1alpha1.MaxCatalogTables + 5 {
		slots.tables = append(slots.tables, cdc.TableInfo{Table: cdc.Table{Schema: "public", Name: fmt.Sprintf("t%04d", i)}, Keyed: true})
	}
	source := handedOver()
	source.Annotations = map[string]string{v1alpha1.CatalogRequestAnnotation: "now"}
	r, c := newSourceReconciler(t, slots, source, sourcesSecret(), connectorWith("RUNNING", map[string]any{"id": int64(0), "state": "RUNNING"}))
	reconcileSource(t, r)
	if catalog := getSource(t, c).Status.Catalog; catalog == nil || len(catalog.Tables) != v1alpha1.MaxCatalogTables || !catalog.Truncated {
		t.Errorf("catalog has %d tables, truncated %t", len(catalog.Tables), catalog.Truncated)
	}
}

func deletedSource(source *v1alpha1.PostgresSource) *v1alpha1.PostgresSource {
	source.DeletionTimestamp = &metav1.Time{Time: testNow}
	return source
}

func TestDeletedSourceDropsItsSlot(t *testing.T) {
	slots := &fakeSlots{}
	inbox := passwordSecret("postgres-password-app-1", "unused")
	r, c := newSourceReconciler(t, slots, deletedSource(handedOver()), sourcesSecret(), connectorWith("RUNNING"), inbox)

	// The connector goes first.
	if result := reconcileSource(t, r); result.RequeueAfter != pollInterval {
		t.Errorf("requeue after %v while the connector runs", result.RequeueAfter)
	}
	if ready := sourceReady(t, getSource(t, c)); ready.Message != "Stopping the connector before dropping the replication slot changeport_app_x1y2z3." || len(slots.calls) != 0 {
		t.Errorf("Ready = %q, calls %v", ready.Message, slots.calls)
	}
	if err := c.Delete(t.Context(), connectorWith("")); err != nil {
		t.Fatal(err)
	}

	// While the connector still holds the slot, it waits.
	slots.dropErr = cdc.ErrSlotActive
	reconcileSource(t, r)
	if ready := sourceReady(t, getSource(t, c)); ready.Reason != v1alpha1.SourceReasonDeleting || !strings.Contains(ready.Message, "let go of the replication slot") {
		t.Errorf("Ready = %s %q", ready.Reason, ready.Message)
	}

	// Without the database, it shows the SQL and keeps trying.
	slots.dropErr = errors.New("Changeport cannot reach db:5432: i/o timeout.")
	if result := reconcileSource(t, r); result.RequeueAfter != time.Minute {
		t.Errorf("requeue after %v while the database is unreachable", result.RequeueAfter)
	}
	ready := sourceReady(t, getSource(t, c))
	if ready.Reason != v1alpha1.SourceReasonDatabaseUnreachable ||
		ready.Message != "Changeport cannot drop the replication slot changeport_app_x1y2z3: Changeport cannot reach db:5432: i/o timeout. It keeps trying. To drop it yourself, run: SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'changeport_app_x1y2z3';" {
		t.Errorf("Ready = %s %q", ready.Reason, ready.Message)
	}

	// Once dropped, the credentials go and so does the source.
	slots.dropErr = nil
	reconcileSource(t, r)
	if got := credentials(t, c); got["app"] != "" || got["app.ca"] != "" || got["billing"] != "other" {
		t.Errorf("credentials after the drop = %v, want only billing's", got)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "app"}, &v1alpha1.PostgresSource{}); !apierrors.IsNotFound(err) {
		t.Errorf("the source: %v, want gone", err)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: inbox.Name}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Errorf("a password Secret not handed over: %v, want deleted", err)
	}
}

func TestDeletedSourceWhoseSlotTheCustomerDropped(t *testing.T) {
	source := deletedSource(handedOver())
	source.Annotations = map[string]string{v1alpha1.SlotDroppedAnnotation: "true"}
	slots := &fakeSlots{}
	r, c := newSourceReconciler(t, slots, source, sourcesSecret())
	reconcileSource(t, r)
	if len(slots.calls) != 0 {
		t.Errorf("calls = %v, want none once the customer dropped the slot", slots.calls)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "app"}, &v1alpha1.PostgresSource{}); !apierrors.IsNotFound(err) {
		t.Errorf("the source: %v, want gone", err)
	}
}

func TestExplain(t *testing.T) {
	source := newSource()
	names, _ := cdc.NamesFor("app", "x1y2z3")
	for trace, want := range map[string]string{
		"PSQLException: FATAL: no pg_hba.conf entry for host \"1.2.3.4\", user \"x\", database \"app\", no encryption":    "The database refused the connection: no pg_hba.conf entry for host \"1.2.3.4\", user \"x\", database \"app\", no encryption. Let the role connect from Changeport's addresses over TLS.",
		"ERROR: replication slot \"changeport_app_x1y2z3\" can no longer get changes":                                     "The database lost the replication slot changeport_app_x1y2z3, probably because it held back more WAL than max_slot_wal_keep_size allows. The source needs a new slot and a new copy of its tables, which Changeport's operators set up with you.",
		"ERROR: publication \"changeport_app_x1y2z3\" does not exist":                                                     "The publication changeport_app_x1y2z3 does not exist. Run the second step's SQL.",
		"ERROR: permission denied for table orders":                                                                       "The database refused the role access: permission denied for table orders. Run the SQL that grants it.",
		"javax.net.ssl.SSLHandshakeException: PKIX path building failed":                                                  "The certificate of app.abc123.us-east-1.rds.amazonaws.com is not trusted: SSLHandshakeException: PKIX path building failed.",
		"java.net.UnknownHostException: app.abc123.us-east-1.rds.amazonaws.com":                                           "Changeport cannot reach app.abc123.us-east-1.rds.amazonaws.com on port 5432. Check that the database is publicly accessible and lets Changeport's addresses in.",
		"java.io.IOException: Could not read /mnt/sources/app":                                                            "Kafka Connect has not received the source's credentials yet; it retries.",
		"org.apache.kafka.connect.errors.ConnectException: boom\n\tat a\nCaused by: java.lang.IllegalStateException: odd": "The connector failed: java.lang.IllegalStateException: odd",
	} {
		if got := Explain(trace, source, names); got != want {
			t.Errorf("Explain(%q) =\n%q\nwant\n%q", trace, got, want)
		}
	}
}

// The Customer controller renders a source's connector once its password
// reached the Connect worker, and drops it once the source is deleted.
func TestConnectorOfASource(t *testing.T) {
	source := newSource()
	if connector(source) != nil {
		t.Error("a source without its password handed over has a connector")
	}
	source.Status.PasswordSecret = "postgres-password-app-1"
	source.Spec.RetentionMs = 3600000
	source.Spec.State = v1alpha1.StateStopped
	got := connector(source)
	if got == nil {
		t.Fatal("no connector")
	}
	want := provisioning.Connector{
		Name: "app-x1y2z3", Host: "app.abc123.us-east-1.rds.amazonaws.com", Port: 5432, Database: "app",
		Role: "changeport_app_x1y2z3", Publication: "changeport_app_x1y2z3", Slot: "changeport_app_x1y2z3",
		TLSMode: "verify-full", CA: true, TableIncludeList: `public\.orders,Sales\.Order\ Lines`,
		RetentionMs: 3600000, Running: false, CredentialsVersion: got.CredentialsVersion,
	}
	if *got != want {
		t.Errorf("connector = %+v, want %+v", *got, want)
	}
	before := got.CredentialsVersion
	source.Spec.Connection.TLS.CA = "-----BEGIN CERTIFICATE-----\nOTHER\n-----END CERTIFICATE-----\n"
	if !strings.HasPrefix(before, "postgres-password-app-1/") || connector(source).CredentialsVersion == before {
		t.Errorf("credentials version %q does not change with the CA", before)
	}
	if connector(deletedSource(source)) != nil {
		t.Error("a deleted source has a connector")
	}
}

// A slot the connector has not created yet leaves no slot status, and is
// read again on the next pass.
func TestSourceWithoutItsSlotYet(t *testing.T) {
	slots := &fakeSlots{state: cdc.SlotState{}}
	r, c := newSourceReconciler(t, slots, handedOver(), sourcesSecret())
	reconcileSource(t, r)
	reconcileSource(t, r)
	if got := getSource(t, c).Status.Slot; got != nil {
		t.Errorf("slot = %+v, want none before it exists", got)
	}
	if len(slots.calls) != 2 {
		t.Errorf("calls = %v, want the slot read on each pass until it exists", slots.calls)
	}
}

func doneTables(source *v1alpha1.PostgresSource) []v1alpha1.TableStatus {
	var tables []v1alpha1.TableStatus
	for _, t := range source.Spec.Tables {
		tables = append(tables, v1alpha1.TableStatus{
			Schema: t.Schema, Name: t.Name, Snapshot: v1alpha1.SnapshotDone,
			Topic: cdc.TopicName(source.Name, cdc.Table{Schema: t.Schema, Name: t.Name}),
		})
	}
	return tables
}

// runningConnector is the source's connector running with its tables, as
// Strimzi reports it once Kafka Connect has its configuration.
func runningConnector(source *v1alpha1.PostgresSource) *unstructured.Unstructured {
	connector := connectorWith("RUNNING", map[string]any{"id": int64(0), "state": "RUNNING"})
	tables := make([]cdc.Table, len(source.Spec.Tables))
	for i, t := range source.Spec.Tables {
		tables[i] = cdc.Table{Schema: t.Schema, Name: t.Name}
	}
	connector.Object["spec"] = map[string]any{"config": map[string]any{"table.include.list": cdc.TableIncludeList(tables)}}
	return connector
}

func TestSourceAsksForEachSnapshotOnce(t *testing.T) {
	source := handedOver()
	database := &fakeSlots{report: passing}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	// The status written before each signal, which the console and the
	// tests may read while the signal is sent, already says the source
	// copies.
	var phases []string
	snapshots.onSignal = func() { phases = append(phases, getSource(t, c).Status.Phase) }

	// One table at a time, after its checks.
	result := reconcileSource(t, r)
	if want := [][]string{{"public.orders"}}; !slices.EqualFunc(snapshots.signals, want, slices.Equal) {
		t.Errorf("signals = %v, want %v", snapshots.signals, want)
	}
	if !slices.Contains(database.calls, "check public.orders") {
		t.Errorf("calls = %v, want the table checked first", database.calls)
	}
	got := getSource(t, c)
	ready := sourceReady(t, got)
	if got.Status.Phase != v1alpha1.PhaseSnapshotting || ready.Status != metav1.ConditionTrue ||
		ready.Message != "Copying the existing rows of 2 of 2 tables, while changes stream." || result.RequeueAfter != pollInterval {
		t.Errorf("status = %s, Ready %s %q, requeue %v", got.Status.Phase, ready.Status, ready.Message, result.RequeueAfter)
	}
	if got.Status.Tables[0].Snapshot != v1alpha1.SnapshotRunning || got.Status.Tables[1].Snapshot != v1alpha1.SnapshotPending || got.Status.Tables[1].Topic != "app.Sales.Order_Lines" {
		t.Errorf("tables = %+v", got.Status.Tables)
	}

	// The status update after the signal is lost: the tables read pending
	// again, but no signal is sent while the first may still run.
	got.Status.Tables = nil
	if err := c.Status().Update(t.Context(), got); err != nil {
		t.Fatal(err)
	}
	reconcileSource(t, r)
	if len(snapshots.signals) != 1 {
		t.Errorf("signals = %v, want one", snapshots.signals)
	}

	// Once the first table is copied, the second is asked for.
	snapshots.notifications = []Notification{
		note("STARTED", map[string]string{"data_collections": "public.orders"}),
		note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.orders", "status": "SUCCEEDED", "total_rows_scanned": "1000"}),
	}
	got = getSource(t, c)
	got.Status.Tables[0].Snapshot = v1alpha1.SnapshotRunning
	if err := c.Status().Update(t.Context(), got); err != nil {
		t.Fatal(err)
	}
	reconcileSource(t, r)
	if want := [][]string{{"public.orders"}, {"Sales.Order Lines"}}; !slices.EqualFunc(snapshots.signals, want, slices.Equal) {
		t.Errorf("signals = %v, want %v", snapshots.signals, want)
	}
	if want := []string{v1alpha1.PhaseSnapshotting, v1alpha1.PhaseSnapshotting}; !slices.Equal(phases, want) {
		t.Errorf("the source's phase as each table was asked for = %v, want %v", phases, want)
	}

	// Once both are copied, the source streams.
	snapshots.notifications = append(snapshots.notifications,
		note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "Sales.Order Lines", "status": "SUCCEEDED", "total_rows_scanned": "7"}))
	reconcileSource(t, r)
	got = getSource(t, c)
	if got.Status.Phase != v1alpha1.PhaseStreaming || got.Status.NotificationsOffset != 3 || got.Status.Tables[0].RowsCopied != 1000 || got.Status.Tables[1].RowsCopied != 7 {
		t.Errorf("status = %s, offset %d, tables %+v", got.Status.Phase, got.Status.NotificationsOffset, got.Status.Tables)
	}
}

// Asked to, the controller copies every table again, once per request.
func TestSourceCopiesItsTablesAgainWhenAsked(t *testing.T) {
	source := handedOver()
	source.Status.Tables = []v1alpha1.TableStatus{
		{Schema: "public", Name: "orders", Topic: "app.public.orders", Snapshot: v1alpha1.SnapshotDone, RowsCopied: 1000, RowsEstimated: 1000},
		{Schema: "Sales", Name: "Order Lines", Topic: "app.Sales.Order_Lines", Snapshot: v1alpha1.SnapshotDone, RowsCopied: 7, RowsEstimated: 7},
	}
	database := &fakeSlots{report: passing}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	reconcileSource(t, r)
	if len(snapshots.signals) != 0 {
		t.Fatalf("signals = %v for copied tables", snapshots.signals)
	}

	requested := getSource(t, c)
	requested.Annotations = map[string]string{v1alpha1.ResnapshotAnnotation: "2026-10-31"}
	if err := c.Update(t.Context(), requested); err != nil {
		t.Fatal(err)
	}
	reconcileSource(t, r)
	got := getSource(t, c)
	if want := [][]string{{"public.orders"}}; !slices.EqualFunc(snapshots.signals, want, slices.Equal) {
		t.Errorf("signals = %v, want %v", snapshots.signals, want)
	}
	if got.Status.Resnapshot != "2026-10-31" || got.Status.Tables[0].Snapshot != v1alpha1.SnapshotRunning ||
		got.Status.Tables[1].Snapshot != v1alpha1.SnapshotPending || got.Status.Tables[1].RowsCopied != 0 {
		t.Errorf("status = %+v", got.Status)
	}

	// The same request is acted on once.
	got.Status.Tables[0] = v1alpha1.TableStatus{Schema: "public", Name: "orders", Topic: "app.public.orders", Snapshot: v1alpha1.SnapshotDone}
	got.Status.Tables[1] = v1alpha1.TableStatus{Schema: "Sales", Name: "Order Lines", Topic: "app.Sales.Order_Lines", Snapshot: v1alpha1.SnapshotDone}
	if err := c.Status().Update(t.Context(), got); err != nil {
		t.Fatal(err)
	}
	reconcileSource(t, r)
	if len(snapshots.signals) != 1 {
		t.Errorf("signals = %v, want no more for the same request", snapshots.signals)
	}
}

// A deleted source's series go with it.
// A lost slot fails the source at once, though Debezium keeps trying to take
// it for half an hour without a word, and the slot is read on every pass
// until the source has a new one.
func TestSourceWithALostSlotFails(t *testing.T) {
	slots := &fakeSlots{state: cdc.SlotState{Exists: true, WALStatus: "lost", RetainedBytes: 1}}
	source := handedOver()
	r, c := newSourceReconciler(t, slots, source, sourcesSecret(), connectorWith("RUNNING"))
	reconcileSource(t, r)
	reconcileSource(t, r)
	got := getSource(t, c)
	ready := sourceReady(t, got)
	if got.Status.Phase != v1alpha1.PhaseFailed || !strings.Contains(ready.Message, "lost the replication slot changeport_app_x1y2z3") {
		t.Errorf("phase %s, Ready %q", got.Status.Phase, ready.Message)
	}

	// Recovered: within the slot interval, a new slot is read at once.
	slots.state = cdc.SlotState{Exists: true, Active: true, WALStatus: "reserved"}
	reconcileSource(t, r)
	reconcileSource(t, r)
	if got := getSource(t, c); got.Status.Phase == v1alpha1.PhaseFailed || got.Status.Slot.WALStatus != "reserved" {
		t.Errorf("after recovery, phase %s, slot %+v", got.Status.Phase, got.Status.Slot)
	}

	// Paused, it says it is paused.
	slots.state = cdc.SlotState{Exists: true, WALStatus: "lost"}
	reconcileSource(t, r)
	stopped := getSource(t, c)
	stopped.Spec.State = v1alpha1.StateStopped
	if err := c.Update(t.Context(), stopped); err != nil {
		t.Fatal(err)
	}
	reconcileSource(t, r)
	if got := getSource(t, c); got.Status.Phase != v1alpha1.PhaseStopped {
		t.Errorf("paused with a lost slot, phase %s", got.Status.Phase)
	}
}

func TestDeletedSourceForgetsItsMetrics(t *testing.T) {
	recordSlot(newSource(), cdc.SlotState{Exists: true, RetainedBytes: 1}, time.Time{}, testNow)
	recordPhase(newSource(), v1alpha1.PhaseStreaming)
	forgetSourceMetrics(newSource())
	for _, gauge := range []*prometheus.GaugeVec{retainedWAL, safeWAL, slotLost, slotChecked} {
		if gauge.DeleteLabelValues("acme", "app") {
			t.Error("a series of the deleted source is left")
		}
	}
	if n := sourcePhase.DeletePartialMatch(prometheus.Labels{"tenant": "acme", "source": "app"}); n != 0 {
		t.Errorf("%d phase series of the deleted source are left", n)
	}
}

// A signal Debezium never answers, such as one a restarting connector read
// and lost, is sent again after a while; one it answered is not.
func TestSourceAsksAgainForAnUnansweredSnapshot(t *testing.T) {
	source := handedOver()
	database := &fakeSlots{report: passing}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	reconcileSource(t, r)
	if asked := getSource(t, c).Status.Tables[0].AskedAt; asked == nil || !asked.Time.Equal(testNow) {
		t.Fatalf("asked at %v, want now", asked)
	}

	// Within the wait, nothing happens.
	r.Now = func() time.Time { return testNow.Add(unansweredAfter - time.Second) }
	reconcileSource(t, r)
	if len(snapshots.signals) != 1 {
		t.Fatalf("signals = %v, want one", snapshots.signals)
	}

	// Unanswered, it is asked for again, and says so meanwhile.
	r.Now = func() time.Time { return testNow.Add(unansweredAfter) }
	reconcileSource(t, r)
	if want := [][]string{{"public.orders"}, {"public.orders"}}; !slices.EqualFunc(snapshots.signals, want, slices.Equal) {
		t.Errorf("signals = %v, want the table asked for again", snapshots.signals)
	}
	orders := getSource(t, c).Status.Tables[0]
	if orders.Snapshot != v1alpha1.SnapshotRunning || orders.AskedAt == nil || !orders.AskedAt.Time.Equal(testNow.Add(unansweredAfter)) {
		t.Errorf("orders = %+v, want it running, asked for again", orders)
	}

	// Answered, it is not asked for again, however long it takes.
	snapshots.notifications = []Notification{note("STARTED", map[string]string{"data_collections": "public.orders"})}
	reconcileSource(t, r)
	r.Now = func() time.Time { return testNow.Add(3 * unansweredAfter) }
	reconcileSource(t, r)
	if orders := getSource(t, c).Status.Tables[0]; len(snapshots.signals) != 2 || orders.AskedAt != nil || orders.Snapshot != v1alpha1.SnapshotRunning {
		t.Errorf("signals = %v, orders = %+v; want no third signal", snapshots.signals, orders)
	}
}

// A scan Debezium gives up on, as when its own threads race over the table,
// is asked for again at once, and failed only when that does not help.
func TestSourceAsksAgainForASnapshotThatFailed(t *testing.T) {
	source := handedOver()
	database := &fakeSlots{report: passing}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	reconcileSource(t, r)
	scanned := func(status string) v1alpha1.TableStatus {
		snapshots.notifications = append(snapshots.notifications, note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.orders", "status": status}))
		reconcileSource(t, r)
		if restartAsked(t, c, source) {
			taskRestarted(t, c, source)
			reconcileSource(t, r)
		}
		return getSource(t, c).Status.Tables[0]
	}
	asked := func() int {
		n := 0
		for _, signal := range snapshots.signals {
			if slices.Contains(signal, "public.orders") {
				n++
			}
		}
		return n
	}
	for try := 2; try <= 3; try++ {
		if orders := scanned("SQL_EXCEPTION"); asked() != try || orders.Snapshot != v1alpha1.SnapshotRunning {
			t.Fatalf("after %d failures, asked %d times and orders = %+v, want it asked for again", try-1, asked(), orders)
		}
	}
	const message = "The connector could not read the table in 3 tries. Check that the role may read it."
	if orders := scanned("SQL_EXCEPTION"); asked() != 3 || orders.Snapshot != v1alpha1.SnapshotFailed || orders.Message != message {
		t.Errorf("after 3 failures, asked %d times and orders = %+v, want it failed", asked(), orders)
	}

	// Copied again on request, it has its tries anew.
	source = getSource(t, c)
	source.Annotations = map[string]string{v1alpha1.ResnapshotAnnotation: "1"}
	if err := c.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	reconcileSource(t, r)
	if orders := scanned("SQL_EXCEPTION"); asked() != 5 || orders.Snapshot != v1alpha1.SnapshotRunning {
		t.Errorf("after a new copy's first failure, asked %d times and orders = %+v, want it asked for again", asked(), orders)
	}
	if orders := scanned("SUCCEEDED"); orders.Snapshot != v1alpha1.SnapshotDone || orders.FailedScans != 0 {
		t.Errorf("after a copy succeeded, orders = %+v, want it done", orders)
	}
}

// hiddenRows is the report of a database whose policies hide rows of
// public.orders, and silent that of one that does not answer.
var (
	hiddenRows = cdc.Report{Results: []cdc.Result{
		{Check: cdc.Tables, Status: cdc.Pass},
		{Check: cdc.ReadAccess, Status: cdc.Fail, Message: "Row-level security hides rows of public.orders."},
	}}
	silent = cdc.Report{Results: []cdc.Result{
		{Check: cdc.Reachable, Status: cdc.Fail, Message: "No answer from db.example.com:5432."},
		{Check: cdc.Tables, Status: cdc.Skipped},
		{Check: cdc.ReadAccess, Status: cdc.Skipped},
	}}
	// timedOut is that of one whose tables could not be listed in time.
	timedOut = cdc.Report{Results: []cdc.Result{
		{Check: cdc.Tables, Status: cdc.Fail, Message: "Listing the tables failed."},
		{Check: cdc.ReadAccess, Status: cdc.Skipped},
	}}
)

const unverified = "The rows are copied, but Changeport could not check yet that its role sees all of them: "

func scanned(table string) Notification {
	return note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": table, "status": "SUCCEEDED", "total_rows_scanned": "30"})
}

// copiedOrders is a source whose copy of public.orders Debezium has just
// finished, with changes to its table's status before.
func copiedOrders(t *testing.T, change func(*v1alpha1.TableStatus), objects ...client.Object) (*PostgresSourceReconciler, client.Client, *fakeSlots, *fakeSnapshots) {
	t.Helper()
	source := handedOver()
	source.Spec.Tables = source.Spec.Tables[:1]
	at := metav1.NewTime(testNow.Add(-10 * time.Minute))
	source.Status.Tables = []v1alpha1.TableStatus{{
		Schema: "public", Name: "orders", Topic: "app.public.orders", Snapshot: v1alpha1.SnapshotRunning, SignalledAt: &at,
	}}
	if change != nil {
		change(&source.Status.Tables[0])
	}
	database := &fakeSlots{report: passing}
	r, c := newSourceReconciler(t, database, append([]client.Object{source, sourcesSecret(), runningConnector(source)}, objects...)...)
	snapshots := &fakeSnapshots{notifications: []Notification{scanned("public.orders")}}
	r.Snapshots = snapshots
	return r, c, database, snapshots
}

// Row-level security turned on during a copy hides the rows not yet read
// from it, without an error: a copy counts only if the role still sees every
// row as it ends.
func TestSourceCopiesAgainATableWhoseRowsWereHiddenDuringTheCopy(t *testing.T) {
	r, c, database, snapshots := copiedOrders(t, func(orders *v1alpha1.TableStatus) {
		orders.Copied, orders.Resyncs = true, []string{"lake/a1"}
	}, resyncingDestination("a1"))
	database.report = hiddenRows
	reconcileSource(t, r)
	orders := getSource(t, c).Status.Tables[0]
	if orders.Snapshot != v1alpha1.SnapshotPending || orders.Message != "Row-level security hides rows of public.orders." || orders.RowsCopied != 0 ||
		!orders.Copied || !slices.Equal(orders.Resyncs, []string{"lake/a1"}) || len(snapshots.signals) != 0 {
		t.Errorf("orders = %+v, signals %v; want it waiting with the reason, still for lake/a1", orders, snapshots.signals)
	}

	database.report = passing
	reconcileSource(t, r)
	if orders := getSource(t, c).Status.Tables[0]; orders.Snapshot != v1alpha1.SnapshotRunning || orders.Message != "" || len(snapshots.signals) != 1 {
		t.Errorf("once its rows show, orders = %+v, signals %v; want it copied again", orders, snapshots.signals)
	}
	snapshots.notifications = append(snapshots.notifications, scanned("public.orders"))
	reconcileSource(t, r)
	if orders := getSource(t, c).Status.Tables[0]; orders.Snapshot != v1alpha1.SnapshotDone || !orders.Copied || orders.RowsCopied != 30 {
		t.Errorf("after the second copy, orders = %+v, want it done", orders)
	}
}

// A copy that ends while the database gives no answer is neither done nor
// made again, however long that takes.
func TestSourceVerifiesACopyOnceTheDatabaseAnswers(t *testing.T) {
	for name, report := range map[string]cdc.Report{"unreachable": silent, "timed out": timedOut} {
		t.Run(name, func(t *testing.T) {
			r, c, database, snapshots := copiedOrders(t, nil)
			database.report = report
			for range 2 {
				reconcileSource(t, r)
				status := getSource(t, c).Status
				orders := status.Tables[0]
				if orders.Snapshot != v1alpha1.SnapshotVerifying || orders.Message != unverified+firstFailure(report) || orders.Copied || orders.RowsCopied != 30 ||
					status.NotificationsOffset != 1 || status.Phase != v1alpha1.PhaseSnapshotting {
					t.Fatalf("phase %s, offset %d, orders = %+v; want them copied, to be verified", status.Phase, status.NotificationsOffset, orders)
				}
			}
			database.report = passing
			reconcileSource(t, r)
			status := getSource(t, c).Status
			if orders := status.Tables[0]; orders.Snapshot != v1alpha1.SnapshotDone || !orders.Copied || orders.Message != "" || status.Phase != v1alpha1.PhaseStreaming || len(snapshots.signals) != 0 {
				t.Errorf("once it answers, phase %s, orders = %+v, signals %v; want it done with the one copy", status.Phase, orders, snapshots.signals)
			}
		})
	}
}

// Hidden rows have the table copied again at once when they show, though it
// was asked for just before.
func TestSourceAsksAgainAtOnceForATableWhoseRowsShowAgain(t *testing.T) {
	source := handedOver()
	source.Spec.Tables = source.Spec.Tables[:1]
	database := &fakeSlots{report: passing}
	r, _ := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	reconcileSource(t, r)
	snapshots.notifications = []Notification{scanned("public.orders")}
	database.report = hiddenRows
	reconcileSource(t, r)
	database.report = passing
	reconcileSource(t, r)
	if len(snapshots.signals) != 2 {
		t.Errorf("signals = %v, want the table asked for again", snapshots.signals)
	}
}

// A table that cannot be verified holds up no other.
func TestATableNotVerifiedLeavesTheOthersCopied(t *testing.T) {
	source := handedOver()
	source.Status.Tables = doneTables(source)
	source.Status.Tables[0].Snapshot, source.Status.Tables[1].Snapshot = v1alpha1.SnapshotVerifying, v1alpha1.SnapshotPending
	database := &fakeSlots{report: passing, reports: map[string]cdc.Report{"public.orders": timedOut}}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	reconcileSource(t, r)
	snapshots.notifications = []Notification{scanned("Sales.Order Lines")}
	reconcileSource(t, r)
	status := getSource(t, c).Status
	if status.Tables[0].Snapshot != v1alpha1.SnapshotVerifying || status.Tables[1].Snapshot != v1alpha1.SnapshotDone || len(snapshots.signals) != 1 {
		t.Errorf("tables = %+v, signals %v; want the second copied and done", status.Tables, snapshots.signals)
	}
	ready := sourceReady(t, getSource(t, c))
	if want := "public.orders waits: " + unverified + firstFailure(timedOut); !strings.HasSuffix(ready.Message, want) {
		t.Errorf("Ready says %q, want it to end with %q", ready.Message, want)
	}
}

// Without the password, the copy waits to be verified, and is not made again.
func TestACopyIsNotMadeAgainForWantOfThePassword(t *testing.T) {
	r, c, database, snapshots := copiedOrders(t, nil)
	secret := sourcesSecret()
	if err := c.Delete(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
	source := getSource(t, c)
	status := source.Status.DeepCopy()
	status.Tables[0].Snapshot = v1alpha1.SnapshotVerifying
	r.verifyCopies(t.Context(), source, cdc.Names{}, status)
	if orders := status.Tables[0]; orders.Snapshot != v1alpha1.SnapshotVerifying || !strings.HasPrefix(orders.Message, unverified) || len(database.calls) != 0 || len(snapshots.signals) != 0 {
		t.Errorf("orders = %+v, calls %v; want it still to be verified", orders, database.calls)
	}
}

// A copy asked for while the last one waits to be verified is made: the last
// one's end does not count for it.
func TestSourceCopiesAgainWhenAskedBeforeTheLastCopyIsVerified(t *testing.T) {
	r, c, database, snapshots := copiedOrders(t, nil)
	database.report = silent
	reconcileSource(t, r)
	source := getSource(t, c)
	source.Annotations = map[string]string{v1alpha1.ResnapshotAnnotation: "1"}
	if err := c.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	reconcileSource(t, r)
	database.report = passing
	reconcileSource(t, r)
	reconcileSource(t, r)
	if orders := getSource(t, c).Status.Tables[0]; orders.Snapshot != v1alpha1.SnapshotRunning || len(snapshots.signals) != 1 {
		t.Errorf("orders = %+v, signals %v; want the new copy running", orders, snapshots.signals)
	}
}

// A table asked for twice may be scanned twice. Its first scan's rows were
// hidden, so it is asked for again: the second scan's end must not let a
// resync join the third, which may have begun before the resync.
func TestATableCopiedAgainForHiddenRowsStaysSignalled(t *testing.T) {
	r, c, database, snapshots := copiedOrders(t, func(orders *v1alpha1.TableStatus) { orders.AskedAgain = true })
	database.report = hiddenRows
	reconcileSource(t, r)
	database.report = passing
	reconcileSource(t, r)
	snapshots.notifications = append(snapshots.notifications, scanned("public.orders"))
	reconcileSource(t, r)
	if orders := getSource(t, c).Status.Tables[0]; orders.Snapshot != v1alpha1.SnapshotDone || orders.SignalledAt == nil || len(snapshots.signals) != 1 {
		t.Errorf("orders = %+v, signals %v; want it done, and signalled while the last signal's scan may run", orders, snapshots.signals)
	}
}

// connectorOf returns the source's connector as it is now.
func connectorOf(t *testing.T, c client.Client, source *v1alpha1.PostgresSource) *unstructured.Unstructured {
	t.Helper()
	connector := runningConnector(source)
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(connector), connector); err != nil {
		t.Fatal(err)
	}
	return connector
}

func restartAsked(t *testing.T, c client.Client, source *v1alpha1.PostgresSource) bool {
	t.Helper()
	return connectorOf(t, c, source).GetAnnotations()["strimzi.io/restart-task"] == "0"
}

// taskRestarted removes the annotation, as Strimzi does once the task has
// restarted.
func taskRestarted(t *testing.T, c client.Client, source *v1alpha1.PostgresSource) {
	t.Helper()
	connector := connectorOf(t, c, source)
	connector.SetAnnotations(nil)
	if err := c.Update(t.Context(), connector); err != nil {
		t.Fatal(err)
	}
}

// Debezium keeps the rows it had read of a table whose scan failed, and sends
// them with the next scan's, after the deletes that came between. Only a new
// task has none.
func TestSourceSignalsNoTableAfterAFailedScanUntilTheTaskRestarted(t *testing.T) {
	for _, c := range []struct {
		name     string
		failures int
		want     []string
	}{
		{"the same table", 1, []string{"public.orders"}},
		{"the next table, once this one's copy failed", scanTries, []string{"Sales.Order Lines"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			source := handedOver()
			database := &fakeSlots{report: passing}
			r, k := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
			snapshots := &fakeSnapshots{}
			r.Snapshots = snapshots
			reconcileSource(t, r)
			for failure := 1; ; failure++ {
				snapshots.notifications = append(snapshots.notifications, note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.orders", "status": "SQL_EXCEPTION"}))
				signals := len(snapshots.signals)
				reconcileSource(t, r)
				reconcileSource(t, r)
				if !restartAsked(t, k, source) || len(snapshots.signals) != signals {
					t.Fatalf("after failure %d, signals = %v with the task's restart asked for: %v; want it asked for, and no signal before it", failure, snapshots.signals, restartAsked(t, k, source))
				}
				taskRestarted(t, k, source)
				reconcileSource(t, r)
				if restartAsked(t, k, source) || len(snapshots.signals) != signals+1 {
					t.Fatalf("after the restart, signals = %v, want one more, and no other restart", snapshots.signals)
				}
				if failure == c.failures {
					break
				}
			}
			if got := snapshots.signals[len(snapshots.signals)-1]; !slices.Equal(got, c.want) {
				t.Errorf("signalled %v, want %v", got, c.want)
			}
		})
	}
}

// The failed scan's signal may not have been the only one outstanding, and
// the restarted task may resume the scan by itself: a scan that ends then may
// not be the last, and began before a resync that asks now.
func TestSourceKeepsResyncsWaitingAfterAFailedScan(t *testing.T) {
	source := handedOver()
	source.Spec.Tables = source.Spec.Tables[:1]
	database := &fakeSlots{report: passing}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	now := testNow
	r.Now = func() time.Time { return now }
	reconcileSource(t, r)
	scanned := func(status string) {
		snapshots.notifications = append(snapshots.notifications, note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.orders", "status": status}))
		reconcileSource(t, r)
	}
	scanned("SQL_EXCEPTION")
	taskRestarted(t, c, source)
	reconcileSource(t, r)
	scanned("SUCCEEDED")
	if err := c.Create(t.Context(), resyncingDestination("a1")); err != nil {
		t.Fatal(err)
	}
	signals := len(snapshots.signals)
	reconcileSource(t, r)
	if got := getSource(t, c).Status.Tables[0]; len(got.Resyncs) != 0 || len(snapshots.signals) != signals {
		t.Errorf("orders = %+v after %d signals, want the resync to wait for a scan of its own", got, len(snapshots.signals))
	}
	now = now.Add(2 * unansweredAfter)
	reconcileSource(t, r)
	reconcileSource(t, r)
	if got := getSource(t, c).Status.Tables[0]; !slices.Equal(got.Resyncs, []string{"lake/a1"}) || len(snapshots.signals) != signals+1 {
		t.Errorf("orders = %+v after %d signals, want the resync's scan asked for", got, len(snapshots.signals))
	}
}

// A table that fails its checks waits, and does not hold up the others.
func TestSourceSnapshotOfATableThatFailsItsChecks(t *testing.T) {
	source := handedOver()
	database := &fakeSlots{}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	database.report = cdc.Report{Results: []cdc.Result{{Check: cdc.Published, Status: cdc.Fail, Message: "The publication changeport_app_x1y2z3 does not publish public.orders. Run the SQL that adds them."}}}
	failFirst := &firstFails{fakeSlots: database}
	r.Database = failFirst
	reconcileSource(t, r)
	if want := [][]string{{"Sales.Order Lines"}}; !slices.EqualFunc(snapshots.signals, want, slices.Equal) {
		t.Errorf("signals = %v, want %v", snapshots.signals, want)
	}
	got := getSource(t, c)
	if got.Status.Tables[0].Snapshot != v1alpha1.SnapshotPending || !strings.HasPrefix(got.Status.Tables[0].Message, "The publication changeport_app_x1y2z3 does not publish public.orders.") {
		t.Errorf("tables = %+v", got.Status.Tables)
	}
	if ready := sourceReady(t, got); !strings.Contains(ready.Message, "public.orders waits: The publication") {
		t.Errorf("Ready = %q, want what the table waits for", ready.Message)
	}
}

// firstFails fails the checks of public.orders only.
type firstFails struct{ *fakeSlots }

func (f *firstFails) Check(ctx context.Context, target cdc.Target) cdc.Report {
	f.fakeSlots.Check(ctx, target)
	if target.Tables[0].Name == "orders" {
		return f.report
	}
	return cdc.Report{}
}

func TestSourceSnapshotWaitsForTheChecks(t *testing.T) {
	source := handedOver()
	database := &fakeSlots{report: cdc.Report{Results: []cdc.Result{
		{Check: cdc.Published, Status: cdc.Fail, Message: "The publication changeport_app_x1y2z3 does not publish Sales.Order Lines. Run the SQL that adds them."},
	}}}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	reconcileSource(t, r)
	if len(snapshots.signals) != 0 {
		t.Errorf("signals = %v before the checks pass", snapshots.signals)
	}
	got := getSource(t, c)
	if got.Status.Tables[0].Snapshot != v1alpha1.SnapshotPending || got.Status.Tables[0].Message != "The publication changeport_app_x1y2z3 does not publish Sales.Order Lines. Run the SQL that adds them." {
		t.Errorf("tables = %+v", got.Status.Tables)
	}
	if ready := sourceReady(t, got); !strings.Contains(ready.Message, "public.orders waits: The publication") {
		t.Errorf("Ready = %q, want what the tables wait for", ready.Message)
	}

	// Once the customer runs the SQL, the next pass asks for a snapshot.
	database.report = cdc.Report{}
	reconcileSource(t, r)
	if want := [][]string{{"public.orders"}}; !slices.EqualFunc(snapshots.signals, want, slices.Equal) {
		t.Errorf("signals = %v once the checks pass, want %v", snapshots.signals, want)
	}
}

// A new table is only snapshotted once Kafka Connect runs the connector with
// it.
func TestSourceSnapshotWaitsForTheConnectorsTables(t *testing.T) {
	source := handedOver()
	connector := runningConnector(source)
	source.Spec.Tables = append(source.Spec.Tables, v1alpha1.PostgresTable{Schema: "public", Name: "invoices"})
	source.Status.Tables = doneTables(source)[:2]
	r, c := newSourceReconciler(t, &fakeSlots{}, source, sourcesSecret(), connector)
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	reconcileSource(t, r)
	if len(snapshots.signals) != 0 {
		t.Errorf("signals = %v before the connector has the new table", snapshots.signals)
	}
	if got := getSource(t, c); got.Status.Tables[2].Snapshot != v1alpha1.SnapshotPending || got.Status.Phase != v1alpha1.PhaseSnapshotting {
		t.Errorf("status = %s %+v", got.Status.Phase, got.Status.Tables)
	}

	// With the new configuration, only the new table is snapshotted.
	updated := runningConnector(source)
	current := &unstructured.Unstructured{}
	current.SetGroupVersionKind(kafkaConnectorGVK)
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "app-x1y2z3"}, current); err != nil {
		t.Fatal(err)
	}
	updated.SetResourceVersion(current.GetResourceVersion())
	if err := c.Update(t.Context(), updated); err != nil {
		t.Fatal(err)
	}
	reconcileSource(t, r)
	if want := [][]string{{"public.invoices"}}; !slices.EqualFunc(snapshots.signals, want, slices.Equal) {
		t.Errorf("signals = %v, want %v", snapshots.signals, want)
	}
}
