package sink

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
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
	"github.com/ReneP92/changeport/internal/provisioning"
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

	// Copied but not verified, its rows may yet be copied again.
	source.Status.Tables[0].Snapshot = v1alpha1.SnapshotVerifying
	if err := c.Status().Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	if d := e.latest(t); len(d.Tables) != 1 || !d.Tables[0].Snapshotting {
		t.Errorf("before the snapshot is verified, tables %+v", d.Tables)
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

func TestTheSupervisorSaysHowToCheckRows(t *testing.T) {
	source := &v1alpha1.PostgresSource{
		ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: testNamespace},
		Spec: v1alpha1.PostgresSourceSpec{
			ID: "src001", RetentionMs: 3_600_000, Connection: v1alpha1.PostgresConnection{Host: "db.example.com", Port: 5433, Database: "shop", TLS: v1alpha1.PostgresTLS{CA: "pem"}},
		},
		Status: v1alpha1.PostgresSourceStatus{Tables: []v1alpha1.TableStatus{{Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotRunning, Copied: true}}},
	}
	destination := landingDestination()
	destination.Annotations = map[string]string{v1alpha1.RowCheckRequestAnnotation: `{"public.orders": "r1", "public.other": "r2"}`}
	destination.Status.Tables[0].RowCheck = &v1alpha1.TableRowCheck{Result: v1alpha1.RowCheckMatch}
	destination.Status.Tables[0].Resync = &v1alpha1.TableResync{State: v1alpha1.ResyncDone, RequestedAt: "r0"}
	s, e, c := newSupervisor(t, destination, source, keySecret(t))
	syncOnce(t, s)

	// Without the source's password its changes land all the same.
	d := e.latest(t)
	if d.Postgres == nil || d.Postgres.Problem != reasonNoPassword || len(d.Requests) != 0 || len(d.CheckRequests) != 1 || d.CheckRequests[tableNamed("orders")] != "r1" {
		t.Errorf("without a password, %+v", d)
	}
	if orders := d.Tables[0]; !orders.Copied || orders.RowCheck == nil || orders.RowCheck.Result != v1alpha1.RowCheckMatch || orders.Resync == nil {
		t.Errorf("the table is %+v", orders)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: provisioning.ConnectSourcesSecret, Namespace: testNamespace}, Data: map[string][]byte{"app": []byte("secret")}}
	if err := c.Create(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	postgres := e.latest(t).Postgres
	if postgres == nil || postgres.Problem != "" {
		t.Fatal("no way to the source's database")
	}
	want := cdc.Connection{Host: "db.example.com", Port: 5433, Database: "shop", User: "changeport_app_src001", Password: "secret", TLSMode: cdc.VerifyFull, CA: "pem"}
	if postgres.Connection != want || postgres.Names.Slot != "changeport_app_src001" || postgres.Retention != time.Hour || postgres.Paused {
		t.Errorf("the source's database is %+v", postgres)
	}
	source.Spec.State = v1alpha1.StateStopped
	if err := c.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	if !e.latest(t).Postgres.Paused {
		t.Error("the source is not paused")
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
		// So is a row check.
		{Table: tableNamed("taken"), RowCheck: &v1alpha1.TableRowCheck{Result: v1alpha1.RowCheckDiffers, Postgres: 7}},
		{Table: tableNamed("orders"), RowCheck: &v1alpha1.TableRowCheck{Result: v1alpha1.RowCheckMatch, Postgres: 3}},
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
	if orders.RowCheck == nil || orders.RowCheck.Postgres != 3 || taken.RowCheck == nil || taken.RowCheck.Postgres != 7 {
		t.Errorf("the row checks are %+v and %+v", orders.RowCheck, taken.RowCheck)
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
		m.due(destination, time.Unix(1_800_000_000, 0))
	}
	if n := testutil.CollectAndCount(m.nextCatchUp); n != 2 {
		t.Errorf("%d destinations say when they next catch up, want both", n)
	}
	lake := func(tables ...DestinationTable) Destination {
		return Destination{Name: "lake", Source: "shop", Tables: tables}
	}
	m.keep(lake(DestinationTable{Table: tableNamed("orders")}, DestinationTable{Table: tableNamed("customers")}))
	// A table the destination no longer lands loses its series, its others
	// keep theirs.
	m.observe("lake", Progress{Table: tableNamed("customers"), State: v1alpha1.TableStopped, Merged: 1})
	m.observe("lake", Progress{Table: tableNamed("items"), State: v1alpha1.TableMerging, Merged: 1})
	m.keep(lake(
		DestinationTable{Table: tableNamed("orders")},
		DestinationTable{Table: tableNamed("items"), CopyOnly: true},
		DestinationTable{Table: tableNamed("lines")},
		DestinationTable{Table: tableNamed("notes"), Stopped: true},
	))
	if err := testutil.CollectAndCompare(m.tableTopic, strings.NewReader(`
# HELP changeport_sink_table_topic 1 for each table the destination lands, with the topic its changes come from.
# TYPE changeport_sink_table_topic gauge
changeport_sink_table_topic{destination="lake",table="public.lines",topic="shop.public.lines"} 1
changeport_sink_table_topic{destination="lake",table="public.notes",topic="shop.public.notes"} 1
changeport_sink_table_topic{destination="lake",table="public.orders",topic="shop.public.orders"} 1
`)); err != nil {
		t.Error(err)
	}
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
	m.streaming("warehouse")
	if n := testutil.CollectAndCount(m.nextCatchUp); n != 1 {
		t.Errorf("%d destinations say when they next catch up, want only lake, as warehouse streams", n)
	}
	if got := testutil.ToFloat64(m.interval.WithLabelValues("warehouse")); got != 0 {
		t.Errorf("a streaming destination's pace is %v s, want 0", got)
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
	if got := testutil.ToFloat64(m.nextCatchUp.WithLabelValues("lake")); got != 1_800_000_000 {
		t.Errorf("lake next catches up at %v, want 1800000000", got)
	}
	if len(families) != 12 {
		t.Errorf("%d families, want lake's 12 without a change's commit time", len(families))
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

// TestAChangedPaceWakesTheEngine: the engine sets its next catch-up by the new
// pace, so that one set from once a day to every minute does not wait out its
// day first.
func TestAChangedPaceWakesTheEngine(t *testing.T) {
	source := &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: testNamespace}}
	destination := landingDestination()
	s, e, c := newSupervisor(t, destination, source, keySecret(t))
	syncOnce(t, s)
	syncOnce(t, s)
	if e.woken(t) {
		t.Error("the engine was woken with nothing changed")
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
		t.Fatal(err)
	}
	destination.Spec.IntervalSeconds = 300
	if err := c.Update(t.Context(), destination); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	if !e.woken(t) {
		t.Error("the changed pace did not wake the engine")
	}
}

func TestAChangedModeWakesTheEngine(t *testing.T) {
	source := &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: testNamespace}}
	destination := landingDestination()
	s, e, c := newSupervisor(t, destination, source, keySecret(t))
	syncOnce(t, s)
	if e.latest(t).Streaming {
		t.Error("a destination without a mode streams")
	}
	for _, mode := range []string{v1alpha1.ModeStreaming, v1alpha1.ModeBatch} {
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
			t.Fatal(err)
		}
		destination.Spec.Mode = mode
		if err := c.Update(t.Context(), destination); err != nil {
			t.Fatal(err)
		}
		syncOnce(t, s)
		if !e.woken(t) {
			t.Errorf("the mode %s did not wake the engine", mode)
		}
		if got := e.latest(t).Streaming; got != (mode == v1alpha1.ModeStreaming) {
			t.Errorf("in the mode %s, streaming is %t", mode, got)
		}
	}
}

// Checks that ran again, as an admin asked or changed the destination, wake
// a streaming engine, which then tries its stopped tables at once. A batch
// one would only resume the warehouse for it.
func TestACheckWakesAStreamingEngine(t *testing.T) {
	for _, mode := range []string{v1alpha1.ModeStreaming, v1alpha1.ModeBatch} {
		t.Run(mode, func(t *testing.T) {
			source := &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: testNamespace}}
			destination := landingDestination()
			destination.Spec.Mode = mode
			destination.Status.Checks = &v1alpha1.DestinationChecks{Generation: 1}
			s, e, c := newSupervisor(t, destination, source, keySecret(t))
			syncOnce(t, s)
			before := e.latest(t).Attention
			update := func(change func(*v1alpha1.SnowflakeDestinationStatus)) {
				if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
					t.Fatal(err)
				}
				change(&destination.Status)
				if err := c.Status().Update(t.Context(), destination); err != nil {
					t.Fatal(err)
				}
				syncOnce(t, s)
			}
			update(func(status *v1alpha1.SnowflakeDestinationStatus) {
				status.Tables[0].State, status.Tables[0].RowsMerged = v1alpha1.TableStopped, 5
				status.Checks.CheckedAt = metav1.Now()
			})
			if e.woken(t) || e.latest(t).Attention != before {
				t.Error("the sink's report, or checks no admin asked for, woke the engine")
			}
			update(func(status *v1alpha1.SnowflakeDestinationStatus) { status.Checks.RequestedAt = "2026-12-27T10:00:00Z" })
			if e.latest(t).Attention == before {
				t.Error("the checks an admin asked for ask for no attention")
			}
			if woken := e.woken(t); woken != (mode == v1alpha1.ModeStreaming) {
				t.Errorf("the checks an admin asked for woke the engine: %t", woken)
			}
			before = e.latest(t).Attention
			update(func(status *v1alpha1.SnowflakeDestinationStatus) { status.Checks.Generation = 2 })
			if e.latest(t).Attention == before {
				t.Error("the checks of a changed destination ask for no attention")
			}
		})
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

// A custom source's destination lands each of its topics that joined the
// source and is not refused, from where it joined; a skip of the message a
// table stopped at wakes the engine, and resumes the table.
func TestACustomDestinationsTopicsLandFromWhereTheyJoined(t *testing.T) {
	const topicID = "0123456789abcdef0123456789abcdef"
	source := &v1alpha1.CustomSource{
		ObjectMeta: metav1.ObjectMeta{Name: "shop", Namespace: testNamespace},
		Spec:       v1alpha1.CustomSourceSpec{Topics: []string{"orders", "refunds", "returns", "payments"}},
		Status: v1alpha1.CustomSourceStatus{Topics: []v1alpha1.CustomSourceTopic{
			{Name: "orders", JoinedAt: []v1alpha1.PartitionOffset{{Partition: 0, Offset: 5}, {Partition: 2, Offset: 7}}},
			{Name: "payments", JoinedAt: []v1alpha1.PartitionOffset{{Partition: 0, Offset: 40}}},
			{Name: "refunds", JoinedAt: []v1alpha1.PartitionOffset{{Partition: 0, Offset: 0}}},
		}},
	}
	stoppedAt := v1alpha1.MessagePlace{Topic: "orders", TopicID: topicID, Partition: 2, Offset: 9}
	copyAt := v1alpha1.MessagePlace{Topic: "payments", TopicID: topicID, Partition: 0, Offset: 41}
	destination := landingDestination()
	destination.Spec.Source, destination.Spec.Tables = "", nil
	destination.Spec.CustomSource, destination.Spec.Topics = "shop", []string{"orders", "refunds", "returns", "payments"}
	destination.Spec.Skips = []v1alpha1.MessagePlace{{Topic: "refunds", TopicID: topicID, Partition: 0, Offset: 1}}
	destination.Status.Tables = []v1alpha1.DestinationTableStatus{
		{Name: "orders", WarehouseTable: "ORDERS", State: v1alpha1.TableStopped, StoppedAt: &stoppedAt},
		{Name: "refunds", WarehouseTable: "REFUNDS", State: v1alpha1.TableRefused},
		{Name: "returns", WarehouseTable: "RETURNS", State: v1alpha1.TablePending},
		{
			Name: "payments", WarehouseTable: "PAYMENTS", State: v1alpha1.TableStopped,
			Resync: &v1alpha1.TableResync{RequestedAt: "2026-12-22T10:00:00Z", Attempt: "a1", State: v1alpha1.ResyncCopying, StoppedAt: &copyAt},
		},
	}
	s, e, c := newSupervisor(t, destination, source, keySecret(t))
	syncOnce(t, s)
	d := e.latest(t)
	if !d.Custom || d.Source != "shop" || len(d.Tables) != 2 {
		t.Fatalf("the destination %+v, want orders and payments: refunds is refused, returns has not joined", d)
	}
	orders := d.Tables[0]
	if orders.Table != (cdc.Table{Name: "orders"}) || !slices.Equal(orders.JoinedAt, []int64{5, 0, 7}) || !orders.Scan.Topic ||
		!orders.Stopped || orders.Resume || len(orders.Skips) != 0 || orders.CopyOnly {
		t.Errorf("orders %+v, want stopped from where it joined, with none of refunds' skips", orders)
	}
	// Its resync as reported goes along, whose copy's stop a pass that
	// fails for now keeps.
	if payments := d.Tables[1]; payments.Table != (cdc.Table{Name: "payments"}) || payments.Resync == nil || payments.Resync.StoppedAt == nil ||
		*payments.Resync.StoppedAt != copyAt || !slices.Equal(payments.JoinedAt, []int64{40}) {
		t.Errorf("payments %+v, want its resync waiting at %+v, from offset 40", payments, copyAt)
	}

	if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
		t.Fatal(err)
	}
	destination.Spec.Skips = append(destination.Spec.Skips, stoppedAt)
	if err := c.Update(t.Context(), destination); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	if !e.woken(t) {
		t.Error("the skip did not wake the engine")
	}
	if orders := e.latest(t).Tables[0]; !orders.Resume || !slices.Equal(orders.Skips, []v1alpha1.MessagePlace{stoppedAt}) {
		t.Errorf("orders %+v, want it resuming past its skip", orders)
	}

	// Skipping the message a resync's copy waits at wakes the engine too.
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
		t.Fatal(err)
	}
	destination.Spec.Skips = append(destination.Spec.Skips, copyAt)
	if err := c.Update(t.Context(), destination); err != nil {
		t.Fatal(err)
	}
	syncOnce(t, s)
	if !e.woken(t) {
		t.Error("the skip of the copy's message did not wake the engine")
	}
	if payments := e.latest(t).Tables[1]; !slices.Equal(payments.Skips, []v1alpha1.MessagePlace{copyAt}) {
		t.Errorf("payments %+v, want its copy reading past its skip", payments)
	}
}

// The message a table stopped at is written with its stop, and goes once
// it resumes.
func TestTheReporterWritesWhereATableStopped(t *testing.T) {
	destination := landingDestination()
	_, _, c := newSupervisor(t, destination)
	r := &StatusReporter{Client: c, Namespace: testNamespace}
	at := v1alpha1.MessagePlace{Topic: "app.public.orders", TopicID: "0123456789abcdef0123456789abcdef", Partition: 1, Offset: 7}
	stoppedAt := func() *v1alpha1.MessagePlace {
		t.Helper()
		if err := r.Report(t.Context(), "warehouse", Progress{Table: tableNamed("orders"), State: v1alpha1.TableStopped, Message: "Not Avro.", StoppedAt: &at}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
			t.Fatal(err)
		}
		return destination.Status.Tables[0].StoppedAt
	}
	if got := stoppedAt(); got == nil || *got != at {
		t.Errorf("stopped at %+v, want %+v", got, at)
	}
	at.Offset = 9
	if got := stoppedAt(); got == nil || got.Offset != 9 {
		t.Errorf("stopped again at %+v, want offset 9", got)
	}
	if err := r.Report(t.Context(), "warehouse", Progress{Table: tableNamed("orders"), State: v1alpha1.TableMerging}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
		t.Fatal(err)
	}
	if orders := destination.Status.Tables[0]; orders.State != v1alpha1.TableMerging || orders.StoppedAt != nil {
		t.Errorf("resumed, orders %+v", orders)
	}
}
