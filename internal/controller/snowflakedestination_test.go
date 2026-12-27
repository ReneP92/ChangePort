package controller

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// fakeWarehouses fails the check a test sets, if any, and records the
// targets it was asked to check.
type fakeWarehouses struct {
	failing snowflake.CheckID
	targets []snowflake.Target
	// checking runs as each check starts.
	checking func()
}

func (f *fakeWarehouses) Check(_ context.Context, target snowflake.Target) snowflake.Report {
	f.targets = append(f.targets, target)
	if f.checking != nil {
		f.checking()
	}
	var report snowflake.Report
	failed := false
	for _, check := range []snowflake.CheckID{
		snowflake.Reachable, snowflake.NetworkPolicy, snowflake.Authentication, snowflake.Role,
		snowflake.Schema, snowflake.Privileges, snowflake.Tables, snowflake.Warehouse,
	} {
		result := snowflake.Result{Check: check, Status: snowflake.Pass, Message: string(check) + " passes."}
		switch {
		case failed:
			result.Status, result.Message = snowflake.Skipped, "Skipped."
		case check == f.failing:
			result.Status, result.Message, failed = snowflake.Fail, "The role may not use the schema: run the setup SQL.", true
		}
		report.Results = append(report.Results, result)
	}
	return report
}

const destinationName = "app-snowflake"

func newDestination() *v1alpha1.SnowflakeDestination {
	destination := validDestination(sourcesNamespaceName, destinationName)
	destination.UID = "destination-uid"
	destination.Generation = 1
	destination.CreationTimestamp = metav1.NewTime(testNow.Add(-time.Hour))
	destination.Spec.Deletes = v1alpha1.DeletesMark
	destination.Spec.IntervalSeconds = 900
	destination.Spec.State = v1alpha1.StateRunning
	return destination
}

// destinationSource is the source the destination reads, which syncs its
// tables.
func destinationSource() *v1alpha1.PostgresSource {
	source := newSource()
	source.Spec.Tables = append(source.Spec.Tables, v1alpha1.PostgresTable{Schema: "auth", Name: "users"}, v1alpha1.PostgresTable{Schema: "public", Name: "users"})
	return source
}

type destinationTest struct {
	t          *testing.T
	reconciler *SnowflakeDestinationReconciler
	client     client.Client
	warehouses *fakeWarehouses
	now        time.Time
}

func newDestinationTest(t *testing.T, objects ...client.Object) *destinationTest {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(&v1alpha1.SnowflakeDestination{}).Build()
	test := &destinationTest{t: t, client: c, warehouses: &fakeWarehouses{}, now: testNow}
	test.reconciler = &SnowflakeDestinationReconciler{
		Client: c, Warehouses: test.warehouses, ResyncInterval: time.Minute,
		Now: func() time.Time { return test.now },
	}
	return test
}

func (d *destinationTest) reconcile(name string) ctrl.Result {
	d.t.Helper()
	result, err := d.reconciler.Reconcile(d.t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: sourcesNamespaceName, Name: name}})
	if err != nil {
		d.t.Fatal(err)
	}
	return result
}

func (d *destinationTest) get(name string) *v1alpha1.SnowflakeDestination {
	d.t.Helper()
	var destination v1alpha1.SnowflakeDestination
	if err := d.client.Get(d.t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: name}, &destination); err != nil {
		d.t.Fatal(err)
	}
	return &destination
}

func (d *destinationTest) updateObject(obj client.Object) {
	d.t.Helper()
	if err := d.client.Update(d.t.Context(), obj); err != nil {
		d.t.Fatal(err)
	}
}

func (d *destinationTest) update(destination *v1alpha1.SnowflakeDestination) {
	d.t.Helper()
	if err := d.client.Update(d.t.Context(), destination); err != nil {
		d.t.Fatal(err)
	}
}

// setTables sets the tables' states, as the sink reports them.
func (d *destinationTest) setTables(states ...string) {
	d.t.Helper()
	destination := d.get(destinationName)
	for i, state := range states {
		destination.Status.Tables[i].State = state
	}
	if err := d.client.Status().Update(d.t.Context(), destination); err != nil {
		d.t.Fatal(err)
	}
}

func destinationCondition(t *testing.T, destination *v1alpha1.SnowflakeDestination, conditionType string) metav1.Condition {
	t.Helper()
	c := meta.FindStatusCondition(destination.Status.Conditions, conditionType)
	if c == nil {
		t.Fatalf("no %s condition: %+v", conditionType, destination.Status)
	}
	return *c
}

func (d *destinationTest) keySecret() *corev1.Secret {
	d.t.Helper()
	var secret corev1.Secret
	if err := d.client.Get(d.t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: v1alpha1.SnowflakeKeySecretPrefix + destinationName}, &secret); err != nil {
		d.t.Fatal(err)
	}
	return &secret
}

func TestDestinationGeneratesItsKey(t *testing.T) {
	d := newDestinationTest(t, newDestination(), destinationSource())
	d.reconcile(destinationName)

	secret := d.keySecret()
	if string(secret.Type) != v1alpha1.SnowflakeKeySecretType || secret.Labels["changeport.io/tenant"] != "acme" {
		t.Errorf("key Secret of type %q with labels %v", secret.Type, secret.Labels)
	}
	if owner := metav1.GetControllerOf(secret); owner == nil || owner.UID != "destination-uid" || owner.Kind != "SnowflakeDestination" {
		t.Errorf("key Secret owned by %+v, want the destination, so that it goes with it", owner)
	}
	key, err := snowflake.ParsePrivateKey(secret.Data[v1alpha1.SnowflakePrivateKeyKey])
	if err != nil {
		t.Fatal(err)
	}
	public, _ := snowflake.PublicKey(&key.PublicKey)
	destination := d.get(destinationName)
	if destination.Status.PublicKey != public {
		t.Errorf("status.publicKey is not the key's public half")
	}
	if target := d.warehouses.targets[0]; target.Account.Key == nil || !target.Account.Key.Equal(key) {
		t.Errorf("the checks ran without the destination's key")
	}

	// The key stays.
	d.now = d.now.Add(time.Hour)
	d.reconcile(destinationName)
	if again := d.keySecret(); string(again.Data[v1alpha1.SnowflakePrivateKeyKey]) != string(secret.Data[v1alpha1.SnowflakePrivateKeyKey]) {
		t.Error("the destination's key changed")
	}
}

// A destination made again under the name of a deleted one, whose key
// Secret the garbage collector has not deleted yet, gets a key of its own.
func TestDestinationReplacesAnotherDestinationsKey(t *testing.T) {
	_, pem, err := snowflake.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	stale := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: sourcesNamespaceName, Name: v1alpha1.SnowflakeKeySecretPrefix + destinationName,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "changeport.io/v1alpha1", Kind: "SnowflakeDestination", Name: destinationName, UID: "deleted-uid", Controller: new(true)}},
		},
		Type: v1alpha1.SnowflakeKeySecretType,
		Data: map[string][]byte{v1alpha1.SnowflakePrivateKeyKey: pem},
	}
	d := newDestinationTest(t, newDestination(), destinationSource(), stale)
	d.reconcile(destinationName)
	secret := d.keySecret()
	if owner := metav1.GetControllerOf(secret); owner == nil || owner.UID != "destination-uid" {
		t.Errorf("key Secret owned by %+v, want the new destination", owner)
	}
	if string(secret.Data[v1alpha1.SnowflakePrivateKeyKey]) == string(pem) {
		t.Error("the new destination took the deleted one's key")
	}
}

func TestDestinationChecksTheAccount(t *testing.T) {
	d := newDestinationTest(t, newDestination(), destinationSource())
	d.reconcile(destinationName)
	if len(d.warehouses.targets) != 1 {
		t.Fatalf("checked %d times, want once", len(d.warehouses.targets))
	}
	account := d.warehouses.targets[0].Account
	if account.Identifier != "ACME-PROD" || account.User != "CHANGEPORT_APP_SNOWFLAKE_A1B2C3" || account.Role != "CHANGEPORT_APP_SNOWFLAKE_A1B2C3" ||
		account.Database != "ANALYTICS" || account.Schema != "APP" || account.Warehouse != "CHANGEPORT_WH" {
		t.Errorf("checked %+v", account)
	}
	if tables := strings.Join(d.warehouses.targets[0].Tables, ","); tables != "ORDERS,Order Lines" {
		t.Errorf("checked the tables %s, want ORDERS,Order Lines", tables)
	}
	destination := d.get(destinationName)
	checks := destination.Status.Checks
	if checks == nil || len(checks.Results) != 8 || checks.FailingSince != nil || !checks.CheckedAt.Time.Equal(testNow) || checks.Generation != 1 {
		t.Fatalf("checks %+v", checks)
	}
	if checked := destinationCondition(t, destination, v1alpha1.ConditionChecked); checked.Status != metav1.ConditionTrue || checked.Reason != v1alpha1.DestinationReasonPassed {
		t.Errorf("Checked = %+v", checked)
	}

	// Passing checks do not run again by themselves, which would wake the
	// warehouse.
	d.now = d.now.Add(24 * time.Hour)
	d.reconcile(destinationName)
	if len(d.warehouses.targets) != 1 {
		t.Errorf("passing checks ran again")
	}

	// They run when the destination changes, and when the console asks.
	destination = d.get(destinationName)
	destination.Spec.Warehouse = "LOADING"
	destination.Generation = 2
	d.update(destination)
	d.reconcile(destinationName)
	if len(d.warehouses.targets) != 2 || d.warehouses.targets[1].Account.Warehouse != "LOADING" {
		t.Errorf("a changed warehouse was not checked")
	}
	destination = d.get(destinationName)
	destination.Annotations = map[string]string{v1alpha1.CheckRequestAnnotation: "2026-10-31T12:00:00Z"}
	d.update(destination)
	d.reconcile(destinationName)
	d.reconcile(destinationName)
	if len(d.warehouses.targets) != 3 {
		t.Errorf("checked %d times, want once more for the console's request", len(d.warehouses.targets))
	}
	if requested := d.get(destinationName).Status.Checks.RequestedAt; requested != "2026-10-31T12:00:00Z" {
		t.Errorf("checks answer the request %q", requested)
	}
}

func TestDestinationRetriesFailingChecks(t *testing.T) {
	d := newDestinationTest(t, newDestination(), destinationSource())
	d.warehouses.failing = snowflake.Schema
	if result := d.reconcile(destinationName); result.RequeueAfter != time.Minute {
		t.Errorf("requeue after %v, want a minute for the retry", result.RequeueAfter)
	}
	destination := d.get(destinationName)
	checked := destinationCondition(t, destination, v1alpha1.ConditionChecked)
	if checked.Status != metav1.ConditionFalse || checked.Reason != v1alpha1.DestinationReasonChecksFailed || checked.Message != "The role may not use the schema: run the setup SQL." {
		t.Errorf("Checked = %+v", checked)
	}
	if ready := destinationCondition(t, destination, v1alpha1.ConditionReady); ready.Reason != v1alpha1.DestinationReasonNotChecked || ready.Message != checked.Message || destination.Status.Phase != v1alpha1.PhasePending {
		t.Errorf("Ready = %+v in phase %s", ready, destination.Status.Phase)
	}

	// Not before the retry is due.
	d.now = d.now.Add(30 * time.Second)
	if result := d.reconcile(destinationName); result.RequeueAfter != 30*time.Second {
		t.Errorf("requeue after %v, want the 30 seconds left", result.RequeueAfter)
	}
	if len(d.warehouses.targets) != 1 {
		t.Errorf("retried early")
	}
	d.now = d.now.Add(30 * time.Second)
	d.reconcile(destinationName)
	if len(d.warehouses.targets) != 2 {
		t.Errorf("did not retry after a minute")
	}

	// Seldom once they have failed for long, and from when they first
	// failed.
	d.now = testNow.Add(2 * time.Hour)
	d.reconcile(destinationName)
	if since := d.get(destinationName).Status.Checks.FailingSince; since == nil || !since.Time.Equal(testNow) {
		t.Errorf("failing since %v, want %v", since, testNow)
	}
	if result := d.reconcile(destinationName); result.RequeueAfter != time.Minute {
		t.Errorf("requeue after %v, want the resync's minute", result.RequeueAfter)
	}
	d.now = d.now.Add(29 * time.Minute)
	d.reconcile(destinationName)
	if len(d.warehouses.targets) != 3 {
		t.Errorf("checked %d times, want no retry within 30 minutes", len(d.warehouses.targets))
	}

	// Once the customer has run the setup SQL, they pass.
	d.warehouses.failing = ""
	d.now = d.now.Add(time.Minute)
	d.reconcile(destinationName)
	destination = d.get(destinationName)
	if destination.Status.Checks.FailingSince != nil || destinationCondition(t, destination, v1alpha1.ConditionChecked).Status != metav1.ConditionTrue {
		t.Errorf("checks %+v", destination.Status.Checks)
	}
}

func TestDestinationSumsUpItsTables(t *testing.T) {
	d := newDestinationTest(t, newDestination(), destinationSource())
	d.reconcile(destinationName)
	destination := d.get(destinationName)
	tables := destination.Status.Tables
	if len(tables) != 2 || tables[0].WarehouseTable != "ORDERS" || tables[0].State != v1alpha1.TablePending || tables[1].WarehouseTable != "Order Lines" {
		t.Fatalf("tables %+v", tables)
	}
	for _, step := range []struct {
		states        []string
		phase, reason string
		ready         metav1.ConditionStatus
		message       string
	}{
		{nil, v1alpha1.PhasePending, v1alpha1.DestinationReasonStarting, metav1.ConditionFalse, "Waiting for the sink to start 2 tables."},
		{
			[]string{v1alpha1.TableCreating, v1alpha1.TableLoading},
			v1alpha1.DestinationPhaseLoading, v1alpha1.DestinationReasonLoading, metav1.ConditionTrue,
			"Landing the first rows of 2 of 2 tables, while the others merge their changes.",
		},
		{
			[]string{v1alpha1.TableMerging, v1alpha1.TableMerging},
			v1alpha1.DestinationPhaseMerging, v1alpha1.DestinationReasonMerging, metav1.ConditionTrue,
			"The changes of 2 tables merge every 15 minutes.",
		},
		{
			[]string{v1alpha1.TableMerging, v1alpha1.TableStopped},
			v1alpha1.DestinationPhaseMerging, v1alpha1.DestinationReasonMerging, metav1.ConditionTrue,
			"The changes of 1 table merge every 15 minutes. 1 of 2 tables is refused or stopped; each table's message says why.",
		},
		{
			[]string{v1alpha1.TableStopped, v1alpha1.TableStopped},
			v1alpha1.PhaseFailed, v1alpha1.DestinationReasonTablesStopped, metav1.ConditionFalse,
			"No table lands.",
		},
	} {
		d.setTables(step.states...)
		d.reconcile(destinationName)
		destination := d.get(destinationName)
		ready := destinationCondition(t, destination, v1alpha1.ConditionReady)
		if destination.Status.Phase != step.phase || ready.Reason != step.reason || ready.Status != step.ready || ready.Message != step.message {
			t.Errorf("tables %v: phase %s, Ready %s %s %q; want %s, %s %s %q", step.states, destination.Status.Phase,
				ready.Status, ready.Reason, ready.Message, step.phase, step.ready, step.reason, step.message)
		}
	}

	destination = d.get(destinationName)
	destination.Spec.Mode = v1alpha1.ModeStreaming
	d.update(destination)
	d.setTables(v1alpha1.TableMerging, v1alpha1.TableMerging)
	d.reconcile(destinationName)
	if got, want := destinationCondition(t, d.get(destinationName), v1alpha1.ConditionReady).Message, "The changes of 2 tables merge as they arrive."; got != want {
		t.Errorf("streaming, Ready says %q, want %q", got, want)
	}
	d.setTables(v1alpha1.TableStopped, v1alpha1.TableStopped)
	d.reconcile(destinationName)

	// A stopped destination says so, and keeps its tables' progress. Its
	// checks, which would resume the warehouse, wait until it runs again.
	destination = d.get(destinationName)
	destination.Spec.State = v1alpha1.StateStopped
	destination.Generation = 2
	d.update(destination)
	d.reconcile(destinationName)
	destination = d.get(destinationName)
	if destination.Status.Phase != v1alpha1.PhaseStopped || destinationCondition(t, destination, v1alpha1.ConditionReady).Reason != v1alpha1.DestinationReasonStopped ||
		destination.Status.Tables[0].State != v1alpha1.TableStopped {
		t.Errorf("stopped: phase %s, tables %+v", destination.Status.Phase, destination.Status.Tables)
	}
	if len(d.warehouses.targets) != 1 {
		t.Errorf("a stopped destination's checks ran")
	}
	if checked := destinationCondition(t, destination, v1alpha1.ConditionChecked); checked.ObservedGeneration != 1 {
		t.Errorf("Checked of generation %d, want the checks' 1", checked.ObservedGeneration)
	}
	destination.Spec.State = v1alpha1.StateRunning
	destination.Generation = 3
	d.update(destination)
	d.reconcile(destinationName)
	if len(d.warehouses.targets) != 2 {
		t.Errorf("checks did not run once the destination runs again")
	}
}

func TestDestinationRefusesTablesThatCannotLand(t *testing.T) {
	destination := newDestination()
	destination.Spec.Tables = []v1alpha1.PostgresTable{
		{Schema: "public", Name: "orders"},
		{Schema: "public", Name: "invoices"},
		{Schema: "public", Name: "users"},
		{Schema: "auth", Name: "users"},
	}
	d := newDestinationTest(t, destination, destinationSource())
	d.reconcile(destinationName)
	tables := d.get(destinationName).Status.Tables
	for i, want := range []struct{ state, message string }{
		{v1alpha1.TablePending, ""},
		{v1alpha1.TableRefused, "The source app does not sync it; add it to the source first."},
		{v1alpha1.TablePending, ""},
		{v1alpha1.TableRefused, "Its warehouse table USERS would be table public.users's too; deliver one of them in another destination, to another schema."},
	} {
		if tables[i].State != want.state || tables[i].Message != want.message {
			t.Errorf("%s.%s: %s %q, want %s %q", tables[i].Schema, tables[i].Name, tables[i].State, tables[i].Message, want.state, want.message)
		}
	}
	if checked := strings.Join(d.warehouses.targets[0].Tables, ","); checked != "ORDERS,USERS" {
		t.Errorf("checked the tables %s, want only those that land", checked)
	}

	// A table that landed, which the source then stops syncing, stops,
	// its warehouse table kept.
	landed := d.get(destinationName)
	landed.Status.Tables[0].State, landed.Status.Tables[0].RowsMerged = v1alpha1.TableMerging, 7
	if err := d.client.Status().Update(t.Context(), landed); err != nil {
		t.Fatal(err)
	}
	withoutOrders := destinationSource()
	var stored v1alpha1.PostgresSource
	if err := d.client.Get(t.Context(), client.ObjectKeyFromObject(withoutOrders), &stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec.Tables = slices.DeleteFunc(stored.Spec.Tables, func(t v1alpha1.PostgresTable) bool { return t.Name == "orders" })
	if err := d.client.Update(t.Context(), &stored); err != nil {
		t.Fatal(err)
	}
	// Every reconcile says the same.
	for range 2 {
		d.reconcile(destinationName)
		orders := d.get(destinationName).Status.Tables[0]
		if want := "The source app no longer syncs it, so it stopped; its warehouse table ORDERS keeps its rows."; orders.State != v1alpha1.TableRefused || orders.Message != want || orders.RowsMerged != 7 {
			t.Errorf("orders, no longer synced: %+v", orders)
		}
	}
	// Synced again, it missed the deletes made meanwhile, until resynced.
	stored.Spec.Tables = append(stored.Spec.Tables, v1alpha1.PostgresTable{Schema: "public", Name: "orders"})
	if err := d.client.Update(t.Context(), &stored); err != nil {
		t.Fatal(err)
	}
	missedSince := testNow
	for range 2 {
		d.now = d.now.Add(time.Minute)
		d.reconcile(destinationName)
		orders := d.get(destinationName).Status.Tables[0]
		if want := "The source app syncs it again, but it missed the changes made while it did not, such as deletes, which its warehouse table ORDERS does not have: resync the table."; orders.State != v1alpha1.TableRefused || orders.Message != want {
			t.Errorf("orders, synced again: %+v", orders)
		}
		// Since it first missed changes, while the source did not sync it.
		if orders.MissedChangesSince == nil || !orders.MissedChangesSince.Time.Equal(missedSince) {
			t.Errorf("orders missed changes since %v, want %v", orders.MissedChangesSince, missedSince)
		}
	}
	// A resync asked for before it missed changes does not put it right,
	// though done since; one asked for since does.
	finished := metav1.NewTime(missedSince.Add(2 * time.Hour))
	for _, requested := range []time.Time{missedSince.Add(-time.Hour), missedSince.Add(time.Hour)} {
		resynced := d.get(destinationName)
		resynced.Status.Tables[0].Resync = &v1alpha1.TableResync{RequestedAt: requested.Format(time.RFC3339Nano), State: v1alpha1.ResyncDone, FinishedAt: &finished}
		if err := d.client.Status().Update(t.Context(), resynced); err != nil {
			t.Fatal(err)
		}
		d.reconcile(destinationName)
		orders := d.get(destinationName).Status.Tables[0]
		if since := requested.After(missedSince); since != (orders.State == v1alpha1.TablePending) || since != (orders.MissedChangesSince == nil) {
			t.Errorf("orders, resynced as asked at %v: %+v", requested, orders)
		}
	}

	// A table the source starts to sync lands, leaving the sink's progress
	// of the others alone.
	d.setTables(v1alpha1.TableMerging)
	source := destinationSource()
	var current v1alpha1.PostgresSource
	if err := d.client.Get(t.Context(), client.ObjectKeyFromObject(source), &current); err != nil {
		t.Fatal(err)
	}
	current.Spec.Tables = append(current.Spec.Tables, v1alpha1.PostgresTable{Schema: "public", Name: "invoices"})
	if err := d.client.Update(t.Context(), &current); err != nil {
		t.Fatal(err)
	}
	if requests := d.reconciler.destinationsOfSource(t.Context(), &current); len(requests) != 1 || requests[0].Name != destinationName {
		t.Errorf("a changed source reconciles %v, want its destination", requests)
	}
	d.reconcile(destinationName)
	tables = d.get(destinationName).Status.Tables
	if tables[0].State != v1alpha1.TableMerging || tables[1].State != v1alpha1.TablePending || tables[1].Message != "" {
		t.Errorf("tables %+v", tables)
	}
}

func TestDestinationWaitsForItsSource(t *testing.T) {
	d := newDestinationTest(t, newDestination())
	d.reconcile(destinationName)
	destination := d.get(destinationName)
	ready := destinationCondition(t, destination, v1alpha1.ConditionReady)
	if ready.Reason != v1alpha1.DestinationReasonWaitingForSource || ready.Message != "The source app does not exist." || destination.Status.PublicKey == "" {
		t.Errorf("Ready = %+v, public key %q", ready, destination.Status.PublicKey)
	}
	if len(d.warehouses.targets) != 0 {
		t.Errorf("checked a destination without its source")
	}
}

// Two destinations into one schema: the later gives way, for the source
// they share, or for each warehouse table they would share.
func TestDestinationsShareNoSchema(t *testing.T) {
	sameSource := newDestination()
	sameSource.Name, sameSource.UID, sameSource.CreationTimestamp = "later", "later-uid", metav1.NewTime(testNow)
	sameSource.Spec.Tables = []v1alpha1.PostgresTable{{Schema: "auth", Name: "users"}}

	other := newSource()
	other.Name = "billing"
	other.Spec.Tables = []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}, {Schema: "public", Name: "payments"}}
	otherSource := newDestination()
	otherSource.Name, otherSource.UID, otherSource.CreationTimestamp = "billing", "billing-uid", metav1.NewTime(testNow)
	otherSource.Spec.Source = "billing"
	otherSource.Spec.Tables = other.Spec.Tables

	// Another schema is another matter.
	elsewhere := otherSource.DeepCopy()
	elsewhere.Name, elsewhere.UID, elsewhere.Spec.Schema = "billing-raw", "raw-uid", "RAW"

	d := newDestinationTest(t, newDestination(), sameSource, otherSource, elsewhere, destinationSource(), other)
	d.reconcile("later")
	later := d.get("later")
	if ready := destinationCondition(t, later, v1alpha1.ConditionReady); ready.Reason != v1alpha1.DestinationReasonRefused ||
		ready.Message != "The destination app-snowflake already delivers the source app into ANALYTICS.APP. Add the tables to it, or deliver them to another schema." ||
		later.Status.Phase != v1alpha1.PhaseFailed {
		t.Errorf("Ready = %+v", ready)
	}

	d.reconcile("billing")
	tables := d.get("billing").Status.Tables
	if tables[0].State != v1alpha1.TableRefused || tables[0].Message != "The destination app-snowflake already delivers into its warehouse table ANALYTICS.APP.ORDERS." ||
		tables[1].State != v1alpha1.TablePending {
		t.Errorf("tables %+v", tables)
	}
	// The first destination gives way to neither.
	d.reconcile(destinationName)
	if tables := d.get(destinationName).Status.Tables; tables[0].State != v1alpha1.TablePending {
		t.Errorf("the first destination's tables %+v", tables)
	}
	d.reconcile("billing-raw")
	if tables := d.get("billing-raw").Status.Tables; tables[0].State != v1alpha1.TablePending {
		t.Errorf("tables in another schema %+v", tables)
	}
}

func TestPace(t *testing.T) {
	for seconds, want := range map[int32]string{60: "every minute", 300: "every 5 minutes", 900: "every 15 minutes", 3600: "every hour", 21600: "every 6 hours", 86400: "once a day"} {
		if got := pace(&v1alpha1.SnowflakeDestination{Spec: v1alpha1.SnowflakeDestinationSpec{IntervalSeconds: seconds}}); got != want {
			t.Errorf("pace(%d) = %q, want %q", seconds, got, want)
		}
	}
}

// A key the destination's Secret lost, and replaced, is not the one the
// customer's user has: the checks run again, and say so.
func TestDestinationWithANewKeyChecksAgain(t *testing.T) {
	d := newDestinationTest(t, newDestination(), destinationSource())
	d.reconcile(destinationName)
	before := d.get(destinationName).Status.PublicKey
	if err := d.client.Delete(t.Context(), d.keySecret()); err != nil {
		t.Fatal(err)
	}
	d.reconcile(destinationName)
	if after := d.get(destinationName).Status.PublicKey; after == before || len(d.warehouses.targets) != 2 {
		t.Errorf("new key %v, checked %d times; want a new key, checked again", after != before, len(d.warehouses.targets))
	}
}

// A Secret of the key Secret's name that is no key Secret, whose type
// cannot change, refuses the destination, rather than leaving it without a
// status.
func TestDestinationWhoseKeySecretNameIsTaken(t *testing.T) {
	taken := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespaceName, Name: v1alpha1.SnowflakeKeySecretPrefix + destinationName},
		Type:       corev1.SecretTypeOpaque,
	}
	d := newDestinationTest(t, newDestination(), destinationSource(), taken)
	d.reconcile(destinationName)
	destination := d.get(destinationName)
	ready := destinationCondition(t, destination, v1alpha1.ConditionReady)
	if ready.Reason != v1alpha1.DestinationReasonRefused || !strings.Contains(ready.Message, "is another Secret") || destination.Status.Phase != v1alpha1.PhaseFailed {
		t.Errorf("Ready = %+v", ready)
	}
	if len(d.warehouses.targets) != 0 || string(d.keySecret().Type) != string(corev1.SecretTypeOpaque) {
		t.Errorf("the destination checked or took over another Secret")
	}
}

// hangingWarehouses answers no check until it is given up on.
type hangingWarehouses struct{}

func (hangingWarehouses) Check(ctx context.Context, _ snowflake.Target) snowflake.Report {
	<-ctx.Done()
	return snowflake.Report{Results: []snowflake.Result{{Check: snowflake.Reachable, Status: snowflake.Fail, Message: "context deadline exceeded"}}}
}

func TestDestinationGivesUpOnChecksThatHang(t *testing.T) {
	d := newDestinationTest(t, newDestination(), destinationSource())
	d.reconciler.Warehouses, d.reconciler.CheckTimeout = hangingWarehouses{}, 50*time.Millisecond
	d.reconcile(destinationName)
	checked := destinationCondition(t, d.get(destinationName), v1alpha1.ConditionChecked)
	if checked.Reason != v1alpha1.DestinationReasonChecksFailed || !strings.HasPrefix(checked.Message, "The check did not finish within 50ms") {
		t.Errorf("Checked = %+v", checked)
	}
	if within := (&SnowflakeDestinationReconciler{}); cmp.Or(within.CheckTimeout, defaultCheckTimeout) != 2*time.Minute {
		t.Error("the checks have no default bound")
	}
}

func TestDestinationRetriesOftenAgainAfterAChange(t *testing.T) {
	d := newDestinationTest(t, newDestination(), destinationSource())
	d.warehouses.failing = snowflake.Schema
	d.reconcile(destinationName)
	d.now = d.now.Add(2 * time.Hour)
	d.reconcile(destinationName)
	destination := d.get(destinationName)
	destination.Spec.Warehouse = "LOADING"
	destination.Generation = 2
	d.update(destination)
	if result := d.reconcile(destinationName); result.RequeueAfter != time.Minute {
		t.Errorf("requeue after %v, want a minute's retry for a destination just changed", result.RequeueAfter)
	}
	if since := d.get(destinationName).Status.Checks.FailingSince; since == nil || !since.Time.Equal(d.now) {
		t.Errorf("failing since %v, want the change's %v", since, d.now)
	}
}

// sinkWritingWarehouses writes the destination's status while it checks,
// as the sink may, so that the controller's status update conflicts.
type sinkWritingWarehouses struct {
	*fakeWarehouses
	d *destinationTest
}

func (s sinkWritingWarehouses) Check(ctx context.Context, target snowflake.Target) snowflake.Report {
	s.d.setTables(v1alpha1.TableCreating)
	return s.fakeWarehouses.Check(ctx, target)
}

func TestDestinationKeepsChecksTheSinkRacedWith(t *testing.T) {
	d := newDestinationTest(t, newDestination(), destinationSource())
	d.reconcile(destinationName)
	destination := d.get(destinationName)
	destination.Generation = 2
	d.update(destination)
	d.reconciler.Warehouses = sinkWritingWarehouses{d.warehouses, d}
	if result := d.reconcile(destinationName); result.RequeueAfter != time.Second {
		t.Errorf("requeue after %v, want a second", result.RequeueAfter)
	}
	destination = d.get(destinationName)
	if destination.Status.Checks.Generation != 2 || destination.Status.Tables[0].State != v1alpha1.TableCreating {
		t.Errorf("checks of generation %d, tables %+v; want the new checks and the sink's progress", destination.Status.Checks.Generation, destination.Status.Tables)
	}
	d.reconciler.Warehouses = d.warehouses
	d.reconcile(destinationName)
	if len(d.warehouses.targets) != 2 {
		t.Errorf("checked %d times, want the raced checks kept", len(d.warehouses.targets))
	}
}

// A table the sink is already merging stays its destination's, even when
// an older destination asks for its warehouse table later; and a
// destination that delivers nothing claims no warehouse table.
func TestDestinationTablesKeepTheirWarehouseTables(t *testing.T) {
	billing := newSource()
	billing.Name = "billing"
	billing.Spec.Tables = []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}, {Schema: "public", Name: "invoices"}}
	younger := newDestination()
	younger.Name, younger.UID, younger.CreationTimestamp = "billing", "billing-uid", metav1.NewTime(testNow)
	younger.Spec.Source = "billing"
	younger.Spec.Tables = []v1alpha1.PostgresTable{{Schema: "public", Name: "invoices"}}
	younger.Status.Tables = []v1alpha1.DestinationTableStatus{{Schema: "public", Name: "invoices", WarehouseTable: "INVOICES", State: v1alpha1.TableMerging, RowsMerged: 1000}}

	older := newDestination()
	older.Spec.Tables = append(older.Spec.Tables, v1alpha1.PostgresTable{Schema: "public", Name: "invoices"})
	source := destinationSource()
	source.Spec.Tables = append(source.Spec.Tables, v1alpha1.PostgresTable{Schema: "public", Name: "invoices"})

	// Refused whole, as the older one delivers its source there.
	refused := newDestination()
	refused.Name, refused.UID, refused.CreationTimestamp = "dup", "dup-uid", metav1.NewTime(testNow)
	refused.Spec.Tables = []v1alpha1.PostgresTable{{Schema: "auth", Name: "users"}}
	third := younger.DeepCopy()
	third.Name, third.UID, third.CreationTimestamp, third.Status = "third", "third-uid", metav1.NewTime(testNow.Add(time.Minute)), v1alpha1.SnowflakeDestinationStatus{}
	third.Spec.Tables = []v1alpha1.PostgresTable{{Schema: "auth", Name: "users"}}
	authUsers := billing.DeepCopy()
	authUsers.Spec.Tables = append(authUsers.Spec.Tables, v1alpha1.PostgresTable{Schema: "auth", Name: "users"})

	d := newDestinationTest(t, older, younger, source, authUsers, refused, third)
	d.reconcile(destinationName)
	tables := d.get(destinationName).Status.Tables
	if tables[2].State != v1alpha1.TableRefused || tables[2].Message != "The destination billing already delivers into its warehouse table ANALYTICS.APP.INVOICES." {
		t.Errorf("the older destination's new table: %+v", tables[2])
	}
	d.reconcile("billing")
	if tables := d.get("billing").Status.Tables; tables[0].State != v1alpha1.TableMerging || tables[0].RowsMerged != 1000 {
		t.Errorf("the merging table: %+v", tables[0])
	}
	d.reconcile("third")
	if tables := d.get("third").Status.Tables; tables[0].State != v1alpha1.TablePending {
		t.Errorf("a table only a refused destination asks for: %+v", tables[0])
	}
}

func TestDestinationOfASourceBeingDeleted(t *testing.T) {
	destination := newDestination()
	destination.Spec.Tables = append(destination.Spec.Tables, v1alpha1.PostgresTable{Schema: "public", Name: "invoices"})
	d := newDestinationTest(t, destination, destinationSource())
	d.reconcile(destinationName)
	source := destinationSource()
	if err := d.client.Get(t.Context(), client.ObjectKeyFromObject(source), source); err != nil {
		t.Fatal(err)
	}
	source.Finalizers = []string{v1alpha1.SourceFinalizer}
	d.updateObject(source)
	if err := d.client.Delete(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	d.reconcile(destinationName)
	got := d.get(destinationName)
	if ready := destinationCondition(t, got, v1alpha1.ConditionReady); ready.Message != "The source app is being deleted." {
		t.Errorf("Ready = %+v", ready)
	}
	if got.Status.Tables[2].State != v1alpha1.TableRefused {
		t.Errorf("a table the source does not sync while it is deleted: %+v", got.Status.Tables[2])
	}
}

// The console shows the setup SQL, which holds the key, before the checks,
// which may take minutes, have run: the key is in the status as they start.
func TestTheKeyIsInTheStatusBeforeTheChecks(t *testing.T) {
	d := newDestinationTest(t, newDestination(), destinationSource())
	var seen []string
	d.warehouses.checking = func() { seen = append(seen, d.get(destinationName).Status.PublicKey) }
	d.reconcile(destinationName)
	if want := d.get(destinationName).Status.PublicKey; len(seen) != 1 || want == "" || seen[0] != want {
		t.Errorf("the key as the checks started %q, want %q", seen, want)
	}
	// A new key is too, and the old key's checks are gone.
	if err := d.client.Delete(t.Context(), d.keySecret()); err != nil {
		t.Fatal(err)
	}
	var checks []*v1alpha1.DestinationChecks
	d.warehouses.checking = func() {
		destination := d.get(destinationName)
		seen, checks = append(seen, destination.Status.PublicKey), append(checks, destination.Status.Checks)
	}
	d.reconcile(destinationName)
	if want := d.get(destinationName).Status.PublicKey; len(seen) != 2 || seen[1] != want || seen[0] == want || checks[0] != nil {
		t.Errorf("the keys as the checks started %q, with checks %+v; want the new key %q, without the old checks", seen, checks, want)
	}
}

func TestDestinationSaysWhetherTheSinkShouldLandIt(t *testing.T) {
	d := newDestinationTest(t, newDestination(), destinationSource())
	tenant := strings.TrimPrefix(sourcesNamespaceName, provisioning.NamespacePrefix)
	lands := func() float64 { return testutil.ToFloat64(destinationLands.WithLabelValues(tenant, destinationName)) }
	d.reconcile(destinationName)
	d.reconcile(destinationName)
	if got := lands(); got != 1 {
		t.Errorf("a checked destination lands %v, want 1", got)
	}
	created := testutil.ToFloat64(destinationCreated.WithLabelValues(tenant, destinationName))
	if want := float64(d.get(destinationName).CreationTimestamp.Unix()); created != want {
		t.Errorf("the destination was made at %v, want %v", created, want)
	}

	destination := d.get(destinationName)
	destination.Spec.State = v1alpha1.StateStopped
	d.update(destination)
	d.reconcile(destinationName)
	d.reconcile(destinationName)
	if got := lands(); got != 0 {
		t.Errorf("a paused destination lands %v, want 0", got)
	}

	if err := d.client.Delete(t.Context(), d.get(destinationName)); err != nil {
		t.Fatal(err)
	}
	d.reconcile(destinationName)
	if destinationLands.DeleteLabelValues(tenant, destinationName) || destinationCreated.DeleteLabelValues(tenant, destinationName) {
		t.Errorf("a deleted destination keeps its series")
	}
}
