package sink

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

const testNamespace = "customer-acme"

// landingDestination is a destination that lands: running, checked and
// ready, with a table the controller refused and one it did not.
func landingDestination() *v1alpha1.SnowflakeDestination {
	return &v1alpha1.SnowflakeDestination{
		ObjectMeta: metav1.ObjectMeta{Name: "warehouse", Namespace: testNamespace, Generation: 1},
		Spec: v1alpha1.SnowflakeDestinationSpec{
			ID: "dest01", Source: "app", Account: "ORG-ACCOUNT", Database: "ANALYTICS", Schema: "APP", Warehouse: "LOADING",
			Tables:          []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}, {Schema: "public", Name: "taken"}},
			IntervalSeconds: 60, State: v1alpha1.StateRunning,
		},
		Status: v1alpha1.SnowflakeDestinationStatus{
			PublicKey: "MIIB",
			Tables: []v1alpha1.DestinationTableStatus{
				{Schema: "public", Name: "orders", WarehouseTable: "ORDERS", State: v1alpha1.TablePending},
				{Schema: "public", Name: "taken", WarehouseTable: "TAKEN", State: v1alpha1.TableRefused},
			},
			Conditions: []metav1.Condition{
				{Type: v1alpha1.ConditionChecked, Status: metav1.ConditionTrue, Reason: v1alpha1.DestinationReasonPassed},
				{Type: v1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: v1alpha1.DestinationReasonStarting},
			},
		},
	}
}

func keySecret(t *testing.T) *corev1.Secret {
	t.Helper()
	_, pem, err := snowflake.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: v1alpha1.SnowflakeKeySecretPrefix + "warehouse", Namespace: testNamespace},
		Data:       map[string][]byte{v1alpha1.SnowflakePrivateKeyKey: pem},
	}
}

// engines are the engines a supervisor ran, each with the destination it
// last had.
type engines struct {
	mu      sync.Mutex
	started int
	live    map[string]func() (Destination, time.Duration)
	wakes   map[string]<-chan struct{}
}

func (e *engines) run(ctx context.Context, latest func() (Destination, time.Duration), wake <-chan struct{}) {
	d, _ := latest()
	e.mu.Lock()
	e.started++
	if e.wakes == nil {
		e.wakes = map[string]<-chan struct{}{}
	}
	e.wakes[d.Name] = wake
	if e.live == nil {
		e.live = map[string]func() (Destination, time.Duration){}
	}
	e.live[d.Name] = latest
	e.mu.Unlock()
	<-ctx.Done()
	e.mu.Lock()
	delete(e.live, d.Name)
	e.mu.Unlock()
}

// latest is the destination a running engine of the landing destination
// has, once it runs.
func (e *engines) latest(t *testing.T) Destination {
	t.Helper()
	const name = "warehouse"
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		e.mu.Lock()
		latest, ok := e.live[name]
		e.mu.Unlock()
		if ok {
			d, _ := latest()
			return d
		}
	}
	t.Fatalf("no engine of %s runs", name)
	return Destination{}
}

func newSupervisor(t *testing.T, objects ...client.Object) (*Supervisor, *engines, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(&v1alpha1.SnowflakeDestination{}, &v1alpha1.PostgresSource{}).Build()
	e := &engines{}
	s := &Supervisor{Client: c, Namespace: testNamespace, Run: e.run, Resync: time.Minute, Logger: slog.New(slog.DiscardHandler)}
	t.Cleanup(s.stopAll)
	return s, e, c
}

func syncOnce(t *testing.T, s *Supervisor) {
	t.Helper()
	if err := s.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestTheSupervisorRunsALandingDestinationsEngine(t *testing.T) {
	source := &v1alpha1.PostgresSource{
		ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: testNamespace},
		Status: v1alpha1.PostgresSourceStatus{Tables: []v1alpha1.TableStatus{
			{Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotRunning},
		}},
	}
	destination := landingDestination()
	s, e, c := newSupervisor(t, destination, source, keySecret(t))
	syncOnce(t, s)

	d := e.latest(t)
	if d.Account.Identifier != "ORG-ACCOUNT" || d.Account.User != "CHANGEPORT_WAREHOUSE_DEST01" || d.Account.Role != d.Account.User ||
		d.Account.Warehouse != "LOADING" || d.Account.Database != "ANALYTICS" || d.Account.Schema != "APP" || d.Account.Key == nil {
		t.Errorf("account %+v", d.Account)
	}
	// The refused table is not landed; the other loads while its source
	// copies its rows.
	if len(d.Tables) != 1 || d.Tables[0].Warehouse != "ORDERS" || !d.Tables[0].Snapshotting {
		t.Errorf("tables %+v", d.Tables)
	}

	// The snapshot done, the running engine has it, without a restart.
	source.Status.Tables[0].Snapshot = v1alpha1.SnapshotDone
	if err := c.Status().Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	if d := e.latest(t); len(d.Tables) != 1 || d.Tables[0].Snapshotting {
		t.Errorf("after the snapshot, tables %+v", d.Tables)
	}
	if e.started != 1 {
		t.Errorf("the engine started %d times", e.started)
	}

	// Stopped, the destination's engine stops.
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
		t.Fatal(err)
	}
	destination.Spec.State = v1alpha1.StateStopped
	if err := c.Update(t.Context(), destination); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	if s.isRunning("warehouse") {
		t.Error("the stopped destination's engine runs")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.live) != 0 {
		t.Error("the stopped engine did not end")
	}
}

func TestOnlyDestinationsThatLandRun(t *testing.T) {
	for name, change := range map[string]func(d *v1alpha1.SnowflakeDestination){
		"stopped":         func(d *v1alpha1.SnowflakeDestination) { d.Spec.State = v1alpha1.StateStopped },
		"without its key": func(d *v1alpha1.SnowflakeDestination) { d.Status.PublicKey = "" },
		"unchecked":       func(d *v1alpha1.SnowflakeDestination) { d.Status.Conditions[0].Status = metav1.ConditionFalse },
		"refused": func(d *v1alpha1.SnowflakeDestination) {
			d.Status.Conditions[1].Reason = v1alpha1.DestinationReasonRefused
		},
		"of another source": func(d *v1alpha1.SnowflakeDestination) { d.Spec.Source = "billing" },
	} {
		t.Run(name, func(t *testing.T) {
			d := landingDestination()
			change(d)
			s, _, _ := newSupervisor(t, d, &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: testNamespace}}, keySecret(t))
			syncOnce(t, s)
			if s.isRunning("warehouse") {
				t.Error("its engine runs")
			}
		})
	}

	t.Run("its key Secret gone", func(t *testing.T) {
		s, _, _ := newSupervisor(t, landingDestination(), &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: testNamespace}})
		syncOnce(t, s)
		if s.isRunning("warehouse") {
			t.Error("its engine runs")
		}
	})
}

func TestTheReporterWritesOnlyTheTablesItMay(t *testing.T) {
	destination := landingDestination()
	_, _, c := newSupervisor(t, destination)
	r := &StatusReporter{Client: c, Namespace: testNamespace}
	at := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	for _, progress := range []Progress{
		{Table: tableNamed("orders"), State: v1alpha1.TableMerging, Merged: 5, LatestChangeAt: at},
		{Table: tableNamed("orders"), State: v1alpha1.TableMerging, Merged: 2, LatestChangeAt: at.Add(-time.Hour)},
		{Table: tableNamed("taken"), State: v1alpha1.TableMerging, Merged: 1},
		{Table: tableNamed("unknown"), State: v1alpha1.TableMerging, Merged: 1},
		// A resync is written apart from the rest, even of a refused table.
		{Table: tableNamed("taken"), Resync: &v1alpha1.TableResync{RequestedAt: "r1", Attempt: "A1B2C3D4", State: v1alpha1.ResyncCopying}, resyncOnly: true},
		{Table: tableNamed("orders"), Resync: &v1alpha1.TableResync{RequestedAt: "r2", State: v1alpha1.ResyncDone}, resyncOnly: true},
	} {
		if err := r.Report(t.Context(), "warehouse", progress); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Report(t.Context(), "deleted", Progress{Table: tableNamed("orders"), State: v1alpha1.TableMerging}); err != nil {
		t.Errorf("a deleted destination: %v", err)
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
		t.Fatal(err)
	}
	orders, taken := destination.Status.Tables[0], destination.Status.Tables[1]
	if orders.State != v1alpha1.TableMerging || orders.RowsMerged != 7 || orders.LatestChangeAt == nil || !orders.LatestChangeAt.Time.Equal(at) {
		t.Errorf("orders %+v", orders)
	}
	if orders.Resync == nil || orders.Resync.State != v1alpha1.ResyncDone {
		t.Errorf("orders' resync %+v", orders.Resync)
	}
	if taken.State != v1alpha1.TableRefused || taken.RowsMerged != 0 {
		t.Errorf("the refused table was written: %+v", taken)
	}
	if taken.Resync == nil || taken.Resync.Attempt != "A1B2C3D4" {
		t.Errorf("the refused table's resync %+v", taken.Resync)
	}
	if len(destination.Status.Tables) != 2 {
		t.Errorf("tables %+v", destination.Status.Tables)
	}
}

func tableNamed(name string) cdc.Table { return cdc.Table{Schema: "public", Name: name} }

func TestAStoppedDestinationsMetricsGo(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewMetrics(registry)
	for _, destination := range []string{"warehouse", "lake"} {
		m.observe(destination, Progress{Table: tableNamed("orders"), State: v1alpha1.TableMerging, Merged: 3, caughtUp: true})
		m.failed(destination, "public.orders", snowflake.KindTransient, false)
		m.batch(destination, "public.orders", 512, 3*time.Second)
		m.pace(destination, 15*time.Minute)
	}
	// A table the destination no longer lands loses its series, its others
	// keep theirs.
	m.observe("lake", Progress{Table: tableNamed("customers"), State: v1alpha1.TableStopped, Merged: 1})
	m.observe("lake", Progress{Table: tableNamed("items"), State: v1alpha1.TableMerging, Merged: 1})
	m.keep("lake", []DestinationTable{
		{Table: tableNamed("orders")},
		{Table: tableNamed("items"), CopyOnly: true},
		{Table: tableNamed("lines")},
		{Table: tableNamed("notes"), Stopped: true},
	})
	if n := testutil.CollectAndCount(m.stopped); n != 4 {
		t.Errorf("%d tables stopped or not, want orders of both destinations, and lake's lines and notes, which have yet to catch up", n)
	}
	// Until a catch-up says otherwise, as their status has them, with when
	// the sink began landing them.
	if testutil.ToFloat64(m.stopped.WithLabelValues("lake", "public.lines")) != 0 || testutil.ToFloat64(m.stopped.WithLabelValues("lake", "public.notes")) != 1 {
		t.Errorf("lines is stopped %v, notes %v, want 0 and 1", testutil.ToFloat64(m.stopped.WithLabelValues("lake", "public.lines")),
			testutil.ToFloat64(m.stopped.WithLabelValues("lake", "public.notes")))
	}
	if n := testutil.CollectAndCount(m.landingSince); n != 2 {
		t.Errorf("%d tables have when the sink began landing them, want lake's lines and notes", n)
	}
	m.forget("warehouse")
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "destination" && label.GetValue() != "lake" {
					t.Errorf("%s has a series of %s", family.GetName(), label.GetValue())
				}
			}
		}
	}
	if len(families) != 10 {
		t.Errorf("%d families, want lake's 10 without a change's commit time", len(families))
	}
	if got := testutil.ToFloat64(m.bytes.WithLabelValues("lake", "public.orders")); got != 512 {
		t.Errorf("lake's orders merged %v bytes, want 512", got)
	}
}

// However many destinations run, only Concurrent tables hold a batch at
// once.
func TestOnlySoManyTablesCatchUpAtOnce(t *testing.T) {
	e := &Engine{Concurrent: 2}
	first, err := e.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.acquire(t.Context()); err != nil {
		t.Fatal(err)
	}
	waiting, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := e.acquire(waiting); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a third table caught up beside two: %v", err)
	}
	first()
	if _, err := e.acquire(t.Context()); err != nil {
		t.Fatalf("a table waits after another finished: %v", err)
	}
}

// woken reports whether the landing destination's engine was woken since
// it last was, without waiting.
func (e *engines) woken(t *testing.T) bool {
	t.Helper()
	e.mu.Lock()
	wake := e.wakes["warehouse"]
	e.mu.Unlock()
	select {
	case <-wake:
		return true
	default:
		return false
	}
}

func TestResyncRequestsAndScansWakeTheEngine(t *testing.T) {
	source := &v1alpha1.PostgresSource{
		ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: testNamespace},
		Status: v1alpha1.PostgresSourceStatus{Tables: []v1alpha1.TableStatus{
			{Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotDone},
			{Schema: "public", Name: "taken", Snapshot: v1alpha1.SnapshotDone},
		}},
	}
	destination := landingDestination()
	// The refused table missed changes: only its resync runs.
	destination.Status.Tables[1].MissedChangesSince = &metav1.Time{Time: time.Now()}
	s, e, c := newSupervisor(t, destination, source, keySecret(t))
	syncOnce(t, s)
	d := e.latest(t)
	if len(d.Tables) != 2 || d.Tables[0].CopyOnly || !d.Tables[1].CopyOnly || len(d.Requests) != 0 {
		t.Fatalf("tables %+v, requests %v", d.Tables, d.Requests)
	}

	// A request wakes the engine; a request of a table the destination does
	// not have is left out.
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
		t.Fatal(err)
	}
	destination.Annotations = map[string]string{v1alpha1.ResyncRequestAnnotation: `{"public.orders":"2026-12-02T10:00:00Z","public.gone":"2026-12-02T10:00:00Z"}`}
	if err := c.Update(t.Context(), destination); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	d = e.latest(t)
	if len(d.Requests) != 1 || d.Requests[cdc.Table{Schema: "public", Name: "orders"}] != "2026-12-02T10:00:00Z" {
		t.Errorf("requests %v", d.Requests)
	}
	if !e.woken(t) {
		t.Error("the request did not wake the engine")
	}

	// The sink's reports do not wake it.
	destination.Status.Tables[0].State = v1alpha1.TableMerging
	destination.Status.Tables[0].Resync = &v1alpha1.TableResync{RequestedAt: "2026-12-02T10:00:00Z", Attempt: "A1B2C3D4", State: v1alpha1.ResyncCopying}
	if err := c.Status().Update(t.Context(), destination); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	if e.woken(t) {
		t.Error("the sink's report woke the engine")
	}

	// The source's scan for the resync wakes it, and is no first copy.
	source.Status.Tables[0].Snapshot, source.Status.Tables[0].Resyncs = v1alpha1.SnapshotRunning, []string{"warehouse/A1B2C3D4"}
	if err := c.Status().Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	if !e.woken(t) {
		t.Error("the scan did not wake the engine")
	}
	if d := e.latest(t); d.Tables[0].Snapshotting || !d.Tables[0].Scan.serves("warehouse/A1B2C3D4") {
		t.Errorf("tables %+v", d.Tables)
	}
}

// A table's catch-ups fail since the first of a run of failures the sink
// tries again, until it catches up or stops.
func TestATablesFailuresSayWhenTheyBegan(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	m.failed("lake", "public.orders", snowflake.KindTransient, false)
	since := testutil.ToFloat64(m.failingSince.WithLabelValues("lake", "public.orders"))
	if since == 0 {
		t.Fatal("no time the failures began")
	}
	time.Sleep(10 * time.Millisecond)
	m.failed("lake", "public.orders", snowflake.KindTransient, false)
	if again := testutil.ToFloat64(m.failingSince.WithLabelValues("lake", "public.orders")); again != since {
		t.Errorf("a second failure moved when they began from %v to %v", since, again)
	}
	m.observe("lake", Progress{Table: tableNamed("orders"), State: v1alpha1.TableMerging, caughtUp: true})
	if n := testutil.CollectAndCount(m.failingSince); n != 0 {
		t.Errorf("a table caught up still fails: %d series", n)
	}
	m.failed("lake", "public.orders", snowflake.KindTransient, false)
	m.failed("lake", "public.orders", snowflake.KindAuthentication, true)
	if n := testutil.CollectAndCount(m.failingSince); n != 0 {
		t.Errorf("a stopped table still fails: %d series", n)
	}
}
