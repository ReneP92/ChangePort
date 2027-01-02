package controller

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/yaml"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/provisioning"
)

// fakeProvisioner reports the progress and deletion state a test sets, and
// records what it was asked to do.
type fakeProvisioner struct {
	progress     provisioning.Progress
	reconcileErr error
	deleted      bool
	left         string
	calls        []string
	// last is the spec of the last call.
	last provisioning.Spec
}

func (f *fakeProvisioner) Reconcile(_ context.Context, spec provisioning.Spec) (provisioning.Progress, error) {
	f.calls = append(f.calls, "reconcile "+spec.CustomerID+" "+spec.Profile.Name+" "+spec.Platform.Name)
	f.last = spec
	return f.progress, f.reconcileErr
}

func (f *fakeProvisioner) Deprovision(_ context.Context, spec provisioning.Spec) error {
	f.calls = append(f.calls, "deprovision "+spec.CustomerID)
	f.last = spec
	return nil
}

func (f *fakeProvisioner) Deleted(context.Context, provisioning.Spec) (bool, string, error) {
	return f.deleted, f.left, nil
}

var (
	issued      = provisioning.Readiness{Ready: true, Status: "Issued"}
	readyPart   = provisioning.Readiness{Ready: true, Status: "Ready"}
	creating    = provisioning.Readiness{Object: "Kafka customer-acme/acme", Status: "NotReady=True (Creating)"}
	waiting     = provisioning.Readiness{Status: "waiting for the listener certificate"}
	noSources   = provisioning.Readiness{Ready: true, Status: "No sources"}
	allReady    = provisioning.Progress{Certificate: issued, Kafka: readyPart, Users: readyPart, Agent: readyPart, CDC: noSources}
	kafkaCreate = provisioning.Progress{Certificate: issued, Kafka: creating, Users: waiting, Agent: waiting, CDC: waiting}
)

const (
	pollInterval   = 10 * time.Second
	resyncInterval = 10 * time.Minute
)

// newCustomer returns the Customer acme, which a test may change before
// creating it.
func newCustomer() *v1alpha1.Customer {
	return &v1alpha1.Customer{
		ObjectMeta: metav1.ObjectMeta{Name: "acme", Generation: 1},
		Spec:       v1alpha1.CustomerSpec{DisplayName: "Acme Corp", Profile: "dev", ClerkOrganizationID: "org_2abc"},
	}
}

func newReconciler(t *testing.T, provisioner Provisioner, objects ...client.Object) (*CustomerReconciler, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objects...).
		WithStatusSubresource(&v1alpha1.Customer{}).
		Build()
	return &CustomerReconciler{
		Client:         c,
		Provisioner:    provisioner,
		Platform:       provisioning.KindPlatform,
		PollInterval:   pollInterval,
		ResyncInterval: resyncInterval,
	}, c
}

func reconcile(t *testing.T, r *CustomerReconciler, name string) (ctrl.Result, error) {
	t.Helper()
	return r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: name}})
}

func get(t *testing.T, c client.Client, name string) *v1alpha1.Customer {
	t.Helper()
	var customer v1alpha1.Customer
	if err := c.Get(t.Context(), types.NamespacedName{Name: name}, &customer); err != nil {
		t.Fatal(err)
	}
	return &customer
}

func condition(t *testing.T, customer *v1alpha1.Customer, conditionType string) metav1.Condition {
	t.Helper()
	c := meta.FindStatusCondition(customer.Status.Conditions, conditionType)
	if c == nil {
		t.Fatalf("no %s condition in %+v", conditionType, customer.Status.Conditions)
	}
	return *c
}

func TestReconcileProvisionsANewCustomer(t *testing.T) {
	provisioner := &fakeProvisioner{progress: kafkaCreate}
	r, c := newReconciler(t, provisioner, newCustomer())
	result, err := reconcile(t, r, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter != pollInterval {
		t.Errorf("requeue after %v, want %v while the cluster is not ready", result.RequeueAfter, pollInterval)
	}
	if len(provisioner.calls) != 1 || provisioner.calls[0] != "reconcile acme dev kind" {
		t.Errorf("provisioner calls = %v, want one reconcile of acme's dev cluster on kind", provisioner.calls)
	}

	customer := get(t, c, "acme")
	if len(customer.Finalizers) != 1 || customer.Finalizers[0] != v1alpha1.Finalizer {
		t.Errorf("finalizers = %v, want %s", customer.Finalizers, v1alpha1.Finalizer)
	}
	if got := customer.Labels[v1alpha1.ClerkOrganizationLabel]; got != "org_2abc" {
		t.Errorf("Clerk organization label = %q, want org_2abc", got)
	}
	if customer.Status.BootstrapAddress != "bootstrap.acme.kafka.changeport.test:9094" {
		t.Errorf("bootstrap address = %q", customer.Status.BootstrapAddress)
	}
	if customer.Status.ObservedGeneration != 1 {
		t.Errorf("observed generation = %d, want 1", customer.Status.ObservedGeneration)
	}
	want := map[string]struct {
		status  metav1.ConditionStatus
		reason  string
		message string
	}{
		v1alpha1.ConditionCertificateIssued: {metav1.ConditionTrue, "Done", "Issued"},
		v1alpha1.ConditionKafkaReady:        {metav1.ConditionFalse, "Pending", "Kafka customer-acme/acme: NotReady=True (Creating)"},
		v1alpha1.ConditionUsersReady:        {metav1.ConditionFalse, "Pending", "waiting for the listener certificate"},
		v1alpha1.ConditionAgentAvailable:    {metav1.ConditionFalse, "Pending", "waiting for the listener certificate"},
		v1alpha1.ConditionReady:             {metav1.ConditionFalse, "KafkaPending", "Kafka customer-acme/acme: NotReady=True (Creating)"},
	}
	for conditionType, w := range want {
		got := condition(t, customer, conditionType)
		if got.Status != w.status || got.Reason != w.reason || got.Message != w.message || got.ObservedGeneration != 1 {
			t.Errorf("%s = %s %s %q (generation %d), want %s %s %q (generation 1)",
				conditionType, got.Status, got.Reason, got.Message, got.ObservedGeneration, w.status, w.reason, w.message)
		}
	}
}

func TestReconcileReportsAReadyCluster(t *testing.T) {
	r, c := newReconciler(t, &fakeProvisioner{progress: allReady}, newCustomer())
	result, err := reconcile(t, r, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter != resyncInterval {
		t.Errorf("requeue after %v, want the resync interval %v", result.RequeueAfter, resyncInterval)
	}
	ready := condition(t, get(t, c, "acme"), v1alpha1.ConditionReady)
	if ready.Status != metav1.ConditionTrue || ready.Message != "Clients can connect to bootstrap.acme.kafka.changeport.test:9094" {
		t.Errorf("Ready = %s %q", ready.Status, ready.Message)
	}
}

// The customer's sources reach the template, and their runtime has a
// condition of its own, which Ready does not wait for.
func TestReconcileRendersTheSourcesAndDestinationsAndReportsCDCApart(t *testing.T) {
	sources := []client.Object{newCustomer()}
	for _, name := range []string{"billing", "app"} {
		sources = append(sources, &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Namespace: "customer-acme", Name: name}})
	}
	// A source of another customer is not acme's.
	sources = append(sources, &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Namespace: "customer-globex", Name: "crm"}})
	for _, d := range []struct{ namespace, name, source string }{{"customer-acme", "warehouse", "app"}, {"customer-acme", "lake", "billing"}, {"customer-globex", "crm", "crm"}} {
		sources = append(sources, &v1alpha1.SnowflakeDestination{ObjectMeta: metav1.ObjectMeta{Namespace: d.namespace, Name: d.name}, Spec: v1alpha1.SnowflakeDestinationSpec{Source: d.source}})
	}
	sources = append(sources, &v1alpha1.SnowflakeDestination{
		ObjectMeta: metav1.ObjectMeta{Namespace: "customer-acme", Name: "orders"},
		Spec:       v1alpha1.SnowflakeDestinationSpec{CustomSource: "shop", Topics: []string{"orders", "payments"}},
	})
	progress := allReady
	progress.CDC = provisioning.Readiness{Object: "KafkaConnect customer-acme/changeport-connect", Status: "NotReady=True (Creating)"}
	provisioner := &fakeProvisioner{progress: progress}
	r, c := newReconciler(t, provisioner, sources...)
	result, err := reconcile(t, r, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if want := []provisioning.Source{{Name: "app"}, {Name: "billing"}}; !slices.Equal(provisioner.last.Sources, want) {
		t.Errorf("sources = %v, want %v, by name", provisioner.last.Sources, want)
	}
	want := []provisioning.Destination{
		{Name: "lake", Source: "billing"},
		{Name: "orders", CustomSource: "shop", Topics: []string{"orders", "payments"}},
		{Name: "warehouse", Source: "app"},
	}
	if !reflect.DeepEqual(provisioner.last.Destinations, want) {
		t.Errorf("destinations = %v, want %v, by name", provisioner.last.Destinations, want)
	}
	if result.RequeueAfter != pollInterval {
		t.Errorf("requeue after %v, want %v while the CDC runtime is not ready", result.RequeueAfter, pollInterval)
	}
	customer := get(t, c, "acme")
	if ready := condition(t, customer, v1alpha1.ConditionReady); ready.Status != metav1.ConditionTrue {
		t.Errorf("Ready = %s %s, want True without the CDC runtime", ready.Status, ready.Message)
	}
	cdc := condition(t, customer, v1alpha1.ConditionCDCReady)
	if cdc.Status != metav1.ConditionFalse || cdc.Reason != "Pending" || cdc.Message != "KafkaConnect customer-acme/changeport-connect: NotReady=True (Creating)" {
		t.Errorf("CDCReady = %s %s %q", cdc.Status, cdc.Reason, cdc.Message)
	}
}

// The customer's custom sources reach the template, by name; one being
// deleted is marked so, which keeps its topics closed to other writers
// until it is gone.
func TestReconcileRendersTheCustomSources(t *testing.T) {
	deleted := metav1.Now()
	objects := []client.Object{
		newCustomer(),
		&v1alpha1.CustomSource{ObjectMeta: metav1.ObjectMeta{Namespace: "customer-acme", Name: "shop"}, Spec: v1alpha1.CustomSourceSpec{Topics: []string{"orders", "payments"}}},
		&v1alpha1.CustomSource{
			ObjectMeta: metav1.ObjectMeta{Namespace: "customer-acme", Name: "old", DeletionTimestamp: &deleted, Finalizers: []string{v1alpha1.CustomSourceFinalizer}},
			Spec:       v1alpha1.CustomSourceSpec{Topics: []string{"legacy"}},
		},
		&v1alpha1.CustomSource{ObjectMeta: metav1.ObjectMeta{Namespace: "customer-globex", Name: "pos"}, Spec: v1alpha1.CustomSourceSpec{Topics: []string{"orders"}}},
	}
	provisioner := &fakeProvisioner{progress: allReady}
	r, _ := newReconciler(t, provisioner, objects...)
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	want := []provisioning.CustomSource{{Name: "old", Topics: []string{"legacy"}, Deleting: true}, {Name: "shop", Topics: []string{"orders", "payments"}}}
	if got := provisioner.last.CustomSources; !slices.EqualFunc(got, want, func(a, b provisioning.CustomSource) bool {
		return a.Name == b.Name && a.Deleting == b.Deleting && slices.Equal(a.Topics, b.Topics)
	}) {
		t.Errorf("custom sources = %+v, want %+v", got, want)
	}
}

// Only what changes the template reconciles the Customer: a custom source's
// topics and its deletion, not its status.
func TestCustomSourceChanged(t *testing.T) {
	before := &v1alpha1.CustomSource{ObjectMeta: metav1.ObjectMeta{Generation: 1}}
	status := before.DeepCopy()
	status.Status.Phase = v1alpha1.CustomSourceReady
	topics := before.DeepCopy()
	topics.Generation = 2
	deleted := before.DeepCopy()
	deleted.DeletionTimestamp = ptr.To(metav1.Now())
	for name, after := range map[string]*v1alpha1.CustomSource{"status": status, "topics": topics, "deletion": deleted} {
		if got, want := customSourceChanged.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}), name != "status"; got != want {
			t.Errorf("a change of its %s reconciles the Customer: %t, want %t", name, got, want)
		}
	}
}

func TestCustomerOfObject(t *testing.T) {
	requests := customerOfObject(t.Context(), &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Namespace: "customer-acme", Name: "app"}})
	if len(requests) != 1 || requests[0].Name != "acme" || requests[0].Namespace != "" {
		t.Errorf("customerOfObject(customer-acme/app) = %v, want Customer acme", requests)
	}
	if requests := customerOfObject(t.Context(), &v1alpha1.SnowflakeDestination{ObjectMeta: metav1.ObjectMeta{Namespace: "customer-acme", Name: "warehouse"}}); len(requests) != 1 || requests[0].Name != "acme" {
		t.Errorf("customerOfObject(customer-acme/warehouse) = %v, want Customer acme", requests)
	}
	if requests := customerOfObject(t.Context(), &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "app"}}); len(requests) != 0 {
		t.Errorf("customerOfObject(default/app) = %v, want none", requests)
	}
}

func TestReconcileWritesNothingWhenNothingChanged(t *testing.T) {
	r, c := newReconciler(t, &fakeProvisioner{progress: allReady}, newCustomer())
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	before := get(t, c, "acme").ResourceVersion
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	if after := get(t, c, "acme").ResourceVersion; after != before {
		t.Errorf("resource version went from %s to %s although nothing changed", before, after)
	}
}

func TestReconcileKeepsTransitionTimesOfUnchangedConditions(t *testing.T) {
	provisioner := &fakeProvisioner{progress: kafkaCreate}
	r, c := newReconciler(t, provisioner, newCustomer())
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	// Condition times have a resolution of one second.
	issuedAt := condition(t, get(t, c, "acme"), v1alpha1.ConditionCertificateIssued).LastTransitionTime
	time.Sleep(1100 * time.Millisecond)
	provisioner.progress = allReady
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	customer := get(t, c, "acme")
	if got := condition(t, customer, v1alpha1.ConditionCertificateIssued).LastTransitionTime; !got.Equal(&issuedAt) {
		t.Errorf("CertificateIssued moved from %v to %v without changing", issuedAt, got)
	}
	if got := condition(t, customer, v1alpha1.ConditionKafkaReady).LastTransitionTime; !got.After(issuedAt.Time) {
		t.Errorf("KafkaReady transitioned at %v, want after %v", got, issuedAt)
	}
}

func TestReconcileReportsProvisioningErrors(t *testing.T) {
	r, c := newReconciler(t, &fakeProvisioner{reconcileErr: errors.New("apply Kafka customer-acme/acme: forbidden")}, newCustomer())
	if _, err := reconcile(t, r, "acme"); err == nil {
		t.Fatal("Reconcile() = nil, want the error so that it retries with backoff")
	}
	ready := condition(t, get(t, c, "acme"), v1alpha1.ConditionReady)
	if ready.Status != metav1.ConditionFalse || ready.Reason != "ProvisioningFailed" || ready.Message != "apply Kafka customer-acme/acme: forbidden" {
		t.Errorf("Ready = %s %s %q", ready.Status, ready.Reason, ready.Message)
	}
}

func TestReconcileRefusesASpecThePlatformCannotRun(t *testing.T) {
	provisioner := &fakeProvisioner{progress: allReady}
	r, c := newReconciler(t, provisioner, newCustomer())
	r.Platform.Zones = 1
	customer := get(t, c, "acme")
	customer.Spec.Profile = "production"
	if err := c.Update(t.Context(), customer); err != nil {
		t.Fatal(err)
	}
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatalf("Reconcile() = %v, want no retry until the Customer changes", err)
	}
	if len(provisioner.calls) != 0 {
		t.Errorf("provisioner calls = %v for a spec the platform cannot run", provisioner.calls)
	}
	if ready := condition(t, get(t, c, "acme"), v1alpha1.ConditionReady); ready.Reason != "InvalidSpec" {
		t.Errorf("Ready reason = %s, want InvalidSpec", ready.Reason)
	}
}

func TestReconcileLabelsTheEnvironment(t *testing.T) {
	staging := newCustomer()
	staging.Name = "acme-staging"
	staging.Spec.Environment = "staging"
	r, c := newReconciler(t, &fakeProvisioner{progress: allReady}, newCustomer(), staging)
	for name, want := range map[string]string{"acme": v1alpha1.DefaultEnvironment, "acme-staging": "staging"} {
		if _, err := reconcile(t, r, name); err != nil {
			t.Fatal(err)
		}
		if got := get(t, c, name).Labels[v1alpha1.EnvironmentLabel]; got != want {
			t.Errorf("%s's environment label = %q, want %q", name, got, want)
		}
	}
}

func TestReconcileRemovesTheClerkLabelWithTheOrganization(t *testing.T) {
	customer := newCustomer()
	customer.Labels = map[string]string{v1alpha1.ClerkOrganizationLabel: "org_old", "team": "sales"}
	customer.Spec.ClerkOrganizationID = ""
	r, c := newReconciler(t, &fakeProvisioner{progress: allReady}, customer)
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	labels := get(t, c, "acme").Labels
	if _, ok := labels[v1alpha1.ClerkOrganizationLabel]; ok || labels["team"] != "sales" {
		t.Errorf("labels = %v, want only the Clerk organization label gone", labels)
	}
}

// deleting deletes a Customer, which its finalizer keeps until the
// reconciler removes it.
func deleting(t *testing.T, c client.Client, name string) {
	t.Helper()
	if err := c.Delete(t.Context(), get(t, c, name)); err != nil {
		t.Fatal(err)
	}
}

// The cluster's readiness, brokers and when it was first ready reach the
// metrics, which a deleted customer's leave.
func TestReconcileExportsTheClustersMetrics(t *testing.T) {
	provisioner := &fakeProvisioner{progress: provisioning.Progress{}}
	r, c := newReconciler(t, provisioner, newCustomer())
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(customerReady.WithLabelValues("acme")); got != 0 {
		t.Errorf("ready = %v while the cluster is created", got)
	}
	if got := testutil.ToFloat64(customerBrokers.WithLabelValues("acme", "dev")); got != 1 {
		t.Errorf("brokers = %v, want the dev profile's 1", got)
	}
	if customerProvisioned.DeleteLabelValues("acme") {
		t.Error("a cluster not ready yet has a provisioning time")
	}

	provisioner.progress = allReady
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	provisioned := get(t, c, "acme").Status.ProvisionedAt
	becameReady := condition(t, get(t, c, "acme"), v1alpha1.ConditionReady).LastTransitionTime
	if provisioned == nil || !provisioned.Equal(&becameReady) {
		t.Fatalf("provisioned at %v, want when it became Ready", provisioned)
	}
	if got := testutil.ToFloat64(customerReady.WithLabelValues("acme")); got != 1 {
		t.Errorf("ready = %v, want 1", got)
	}
	if got := testutil.ToFloat64(customerProvisioned.WithLabelValues("acme")); got != float64(provisioned.Unix()) {
		t.Errorf("provisioned metric = %v", got)
	}

	// Not ready again, it stays provisioned.
	provisioner.progress = provisioning.Progress{}
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	if again := get(t, c, "acme").Status.ProvisionedAt; again == nil || !again.Equal(provisioned) {
		t.Errorf("provisioned at %v after the cluster went down, want %v", again, provisioned)
	}

	deleting(t, c, "acme")
	provisioner.left = "Namespace customer-acme is being deleted"
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	if customerReady.DeleteLabelValues("acme") || customerProvisioned.DeleteLabelValues("acme") ||
		customerBrokers.DeletePartialMatch(prometheus.Labels{"tenant": "acme"}) != 0 {
		t.Error("a customer being deleted keeps its series")
	}
}

// A customer's alert thresholds are its settings', or the defaults; an alert
// that is off has none.
func TestReconcileExportsTheAlertThresholds(t *testing.T) {
	r, c := newReconciler(t, &fakeProvisioner{progress: allReady}, newCustomer())
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	threshold := func(alert string) float64 {
		t.Helper()
		return testutil.ToFloat64(alertThreshold.WithLabelValues("acme", alert))
	}
	if got := threshold("ConsumerGroupLagHigh"); got != 600 {
		t.Errorf("default lag threshold = %v, want 600", got)
	}
	if got := threshold("TopicRequestErrors"); got != 0.05 {
		t.Errorf("default error threshold = %v, want 0.05", got)
	}
	// The Postgres sources', in the units of the metrics they compare with.
	if got := threshold("PostgresSourceBehind"); got != 900 {
		t.Errorf("default source behind threshold = %v, want 900 seconds", got)
	}
	if got := threshold("PostgresSourceRetainedWALHigh"); got != 20e9 {
		t.Errorf("default retained WAL threshold = %v, want 20e9 bytes", got)
	}
	if got := threshold("PostgresSourceSlotFilling"); got != 0.5 {
		t.Errorf("default slot filling threshold = %v, want 0.5", got)
	}
	for _, alert := range []string{"PostgresSourceSchemaChangeBreaking", "CustomSourceSchemaChangeBreaking"} {
		if got := threshold(alert); got != 1 {
			t.Errorf("the schema change alert %s = %v, want 1 for on", alert, got)
		}
	}
	// The Snowflake destinations': one in seconds, one only on or off.
	if got := threshold("SnowflakeTableBehind"); got != 1800 {
		t.Errorf("default destination behind threshold = %v, want 1800 seconds", got)
	}
	if got := threshold("SnowflakeTableStopped"); got != 1 {
		t.Errorf("the table stopped alert = %v, want 1 for on", got)
	}
	if got := threshold("PostgresSourceNumbersLeftOut"); got != 1 {
		t.Errorf("the alert on numbers left out = %v, want 1 for on", got)
	}
	if got := threshold("SnowflakeRowCountsDiffer"); got != 1 {
		t.Errorf("the row counts alert = %v, want 1 for on", got)
	}
	if got := threshold("SnowflakeStreamBehind"); got != 60 {
		t.Errorf("default streaming threshold = %v, want 60 seconds", got)
	}

	settings := &v1alpha1.AlertSettings{
		ObjectMeta: metav1.ObjectMeta{Namespace: "customer-acme", Name: v1alpha1.AlertSettingsName},
		Spec:       v1alpha1.DefaultAlertSettings,
	}
	settings.Spec.ConsumerLag.Seconds = 120
	settings.Spec.Throttling.Enabled = false
	settings.Spec.SourceRetainedWAL.Gigabytes = 2
	settings.Spec.SourceSlotFilling.Enabled = false
	settings.Spec.DestinationStopped.Enabled = false
	settings.Spec.DestinationStreamBehind.Enabled = false
	settings.Spec.DestinationRowCounts.Enabled = false
	settings.Spec.SourceSchemaChange.Enabled = false
	settings.Spec.SourceNumbersLeftOut.Enabled = false
	if err := c.Create(t.Context(), settings); err != nil {
		t.Fatal(err)
	}
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	if got := threshold("ConsumerGroupLagHigh"); got != 120 {
		t.Errorf("lag threshold = %v, want the settings' 120", got)
	}
	if alertThreshold.DeleteLabelValues("acme", "ClientThrottled") {
		t.Error("the throttling alert is off, but has a threshold")
	}
	if got := threshold("PostgresSourceRetainedWALHigh"); got != 2e9 {
		t.Errorf("retained WAL threshold = %v, want the settings' 2e9 bytes", got)
	}
	if alertThreshold.DeleteLabelValues("acme", "PostgresSourceSlotFilling") {
		t.Error("the slot filling alert is off, but has a threshold")
	}
	if alertThreshold.DeleteLabelValues("acme", "SnowflakeTableStopped") {
		t.Error("the table stopped alert is off, but has a threshold")
	}
	if alertThreshold.DeleteLabelValues("acme", "PostgresSourceNumbersLeftOut") {
		t.Error("the alert on numbers left out is off, but has a threshold")
	}
	if alertThreshold.DeleteLabelValues("acme", "SnowflakeRowCountsDiffer") {
		t.Error("the row counts alert is off, but has a threshold")
	}
	if alertThreshold.DeleteLabelValues("acme", "SnowflakeStreamBehind") {
		t.Error("the streaming alert is off, but has a threshold")
	}
	for _, alert := range []string{"PostgresSourceSchemaChangeBreaking", "CustomSourceSchemaChangeBreaking"} {
		if alertThreshold.DeleteLabelValues("acme", alert) {
			t.Errorf("the schema change alert %s is off, but has a threshold", alert)
		}
	}
}

func TestReconcileDeprovisionsADeletedCustomer(t *testing.T) {
	provisioner := &fakeProvisioner{progress: allReady, left: "Namespace customer-acme is being deleted"}
	r, c := newReconciler(t, provisioner, newCustomer())
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	deleting(t, c, "acme")

	result, err := reconcile(t, r, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter != pollInterval {
		t.Errorf("requeue after %v, want %v while the cluster is being deleted", result.RequeueAfter, pollInterval)
	}
	ready := condition(t, get(t, c, "acme"), v1alpha1.ConditionReady)
	if ready.Reason != "Deprovisioning" || ready.Message != "Namespace customer-acme is being deleted" {
		t.Errorf("Ready = %s %q", ready.Reason, ready.Message)
	}

	provisioner.deleted = true
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	var gone v1alpha1.Customer
	if err := c.Get(t.Context(), types.NamespacedName{Name: "acme"}, &gone); err == nil {
		t.Errorf("the Customer is still there with finalizers %v", gone.Finalizers)
	}
	want := []string{"reconcile acme dev kind", "deprovision acme", "deprovision acme"}
	if !slices.Equal(provisioner.calls, want) {
		t.Errorf("provisioner calls = %v, want %v", provisioner.calls, want)
	}
}

func TestReconcileKeepsAProtectedClusterUntilProtectionIsOff(t *testing.T) {
	customer := newCustomer()
	customer.Spec.DeletionProtection = true
	provisioner := &fakeProvisioner{progress: allReady, deleted: true}
	r, c := newReconciler(t, provisioner, customer)
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	// The cluster is provisioned protected, which labels its namespace.
	if !provisioner.last.DeletionProtection {
		t.Error("a protected Customer was reconciled without deletion protection")
	}
	deleting(t, c, "acme")
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	protected := get(t, c, "acme")
	if ready := condition(t, protected, v1alpha1.ConditionReady); ready.Reason != "DeletionProtected" {
		t.Errorf("Ready reason = %s, want DeletionProtected", ready.Reason)
	}
	if got := provisioner.calls[len(provisioner.calls)-1]; got == "deprovision acme" {
		t.Fatal("a protected cluster was deprovisioned")
	}

	protected.Spec.DeletionProtection = false
	if err := c.Update(t.Context(), protected); err != nil {
		t.Fatal(err)
	}
	if _, err := reconcile(t, r, "acme"); err != nil {
		t.Fatal(err)
	}
	if got := provisioner.calls[len(provisioner.calls)-1]; got != "deprovision acme" || provisioner.last.DeletionProtection {
		t.Errorf("last provisioner call = %s with protection %t, want the deprovisioning once protection is off", got, provisioner.last.DeletionProtection)
	}
}

func TestReconcileIgnoresAMissingCustomer(t *testing.T) {
	provisioner := &fakeProvisioner{}
	r, _ := newReconciler(t, provisioner)
	if result, err := reconcile(t, r, "gone"); err != nil || result != (ctrl.Result{}) || len(provisioner.calls) != 0 {
		t.Errorf("Reconcile() of a missing Customer = %+v, %v after calls %v", result, err, provisioner.calls)
	}
}

// The CRD offers exactly the provisioner's profiles.
func TestCRDProfilesAreTheProvisioners(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "deploy", "base", "provisioner", "changeport.io_customers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(data, &crd); err != nil {
		t.Fatal(err)
	}
	var offered []string
	for _, value := range crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties["profile"].Enum {
		var profile string
		if err := json.Unmarshal(value.Raw, &profile); err != nil {
			t.Fatal(err)
		}
		offered = append(offered, profile)
	}
	known := slices.Sorted(maps.Keys(provisioning.Profiles))
	slices.Sort(offered)
	if !slices.Equal(offered, known) {
		t.Errorf("the CRD offers the profiles %v, the provisioner knows %v", offered, known)
	}
}

func TestReconcileLeavesConflictsToTheNextReconciliation(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	// Someone else changed the Customer between the read and the write.
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(newCustomer()).
		WithStatusSubresource(&v1alpha1.Customer{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
				return apierrors.NewConflict(schema.GroupResource{Group: "changeport.io", Resource: "customers"}, "acme", errors.New("the object has been modified"))
			},
		}).
		Build()
	r := &CustomerReconciler{Client: c, Provisioner: &fakeProvisioner{progress: allReady}, Platform: provisioning.KindPlatform}
	if result, err := reconcile(t, r, "acme"); err != nil || result != (ctrl.Result{}) {
		t.Errorf("Reconcile() after a conflict = %+v, %v; want no error, since the change triggers another reconciliation", result, err)
	}
}
