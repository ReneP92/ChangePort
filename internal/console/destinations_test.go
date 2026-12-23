package console

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// TestKubeDestinationsAsTheConsole runs KubeDestinations as the console's
// service account, against the resource's validation: the console changes
// destinations, but never their status, and neither reads nor plants their
// keys.
func TestKubeDestinationsAsTheConsole(t *testing.T) {
	admin, console := startAPIServer(t)
	ctx := t.Context()
	if err := admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "customer-acme"}}); err != nil {
		t.Fatal(err)
	}
	destinations := KubeDestinations{Client: console}
	destination := &v1alpha1.SnowflakeDestination{
		ObjectMeta: metav1.ObjectMeta{Name: "lake"},
		Spec: v1alpha1.SnowflakeDestinationSpec{
			ID: snowflake.NewID(), Source: "app", Account: "ACME-ANALYTICS", Database: "ACME_ANALYTICS", Schema: "APP", Warehouse: "CHANGEPORT_WH",
			Tables:  []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}},
			Deletes: v1alpha1.DeletesMark, IntervalSeconds: snowflake.DefaultIntervalSeconds, State: v1alpha1.StateRunning,
		},
	}
	// Every pace passes the resource's validation.
	for _, pace := range snowflake.Paces {
		paced := &v1alpha1.SnowflakeDestination{ObjectMeta: metav1.ObjectMeta{Name: "paced", Namespace: "customer-acme"}, Spec: destination.Spec}
		paced.Spec.IntervalSeconds = pace.IntervalSeconds
		if err := console.Create(ctx, paced, client.DryRunAll); err != nil {
			t.Errorf("the pace %s: %v", pace.Label, err)
		}
	}
	if err := destinations.Create(ctx, "acme", destination); err != nil {
		t.Fatal(err)
	}
	again := &v1alpha1.SnowflakeDestination{ObjectMeta: metav1.ObjectMeta{Name: "lake"}, Spec: destination.Spec}
	if err := destinations.Create(ctx, "acme", again); !errors.Is(err, ErrDestinationExists) {
		t.Errorf("creating the destination again = %v, want ErrDestinationExists", err)
	}
	got, err := destinations.Get(ctx, "acme", "lake")
	if err != nil || got == nil || got.Spec.ID != destination.Spec.ID {
		t.Fatalf("Get() = %+v, %v", got, err)
	}
	if list, err := destinations.List(ctx, "acme"); err != nil || len(list) != 1 {
		t.Errorf("List() = %d destinations, %v", len(list), err)
	}
	if missing, err := destinations.Get(ctx, "acme", "Not_A_Name"); missing != nil || err != nil {
		t.Errorf("Get() of an invalid name = %v, %v", missing, err)
	}

	// The console asks the controller for the checks.
	requested, err := destinations.RequestChecks(ctx, got)
	if err != nil || got.Annotations[v1alpha1.CheckRequestAnnotation] != requested {
		t.Fatalf("RequestChecks() = %q, %v; annotations %v", requested, err, got.Annotations)
	}
	// Resyncs of two tables asked for at once both stay, each from a
	// destination read before the other.
	got.Spec.Tables = append(got.Spec.Tables, v1alpha1.PostgresTable{Schema: "public", Name: "customers"})
	if err := destinations.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, name := range []string{"orders", "customers"} {
		stale := got.DeepCopy()
		wg.Go(func() {
			if _, err := destinations.RequestResync(ctx, stale, cdc.Table{Schema: "public", Name: name}); err != nil {
				t.Errorf("RequestResync(%s) = %v", name, err)
			}
		})
	}
	wg.Wait()
	if err := console.Get(ctx, client.ObjectKeyFromObject(got), got); err != nil {
		t.Fatal(err)
	}
	var requests map[string]string
	if err := json.Unmarshal([]byte(got.Annotations[v1alpha1.ResyncRequestAnnotation]), &requests); err != nil || len(requests) != 2 || requests["public.orders"] == "" || requests["public.customers"] == "" {
		t.Errorf("the requests %v, %v", requests, err)
	}
	// So do those of a custom source's two topics.
	lake := &v1alpha1.SnowflakeDestination{ObjectMeta: metav1.ObjectMeta{Name: "shop-lake"}, Spec: destination.Spec}
	lake.Spec.ID, lake.Spec.Schema, lake.Spec.Source, lake.Spec.Tables = snowflake.NewID(), "SHOP", "", nil
	lake.Spec.CustomSource, lake.Spec.Topics = "shop", []string{"orders", "payments"}
	if err := destinations.Create(ctx, "acme", lake); err != nil {
		t.Fatal(err)
	}
	for _, topic := range lake.Spec.Topics {
		stale := lake.DeepCopy()
		wg.Go(func() {
			if _, err := destinations.RequestResync(ctx, stale, cdc.Table{Name: topic}); err != nil {
				t.Errorf("RequestResync(%s) = %v", topic, err)
			}
		})
	}
	wg.Wait()
	if err := console.Get(ctx, client.ObjectKeyFromObject(lake), lake); err != nil {
		t.Fatal(err)
	}
	requests = nil
	if err := json.Unmarshal([]byte(lake.Annotations[v1alpha1.ResyncRequestAnnotation]), &requests); err != nil || len(requests) != 2 || requests["orders"] == "" || requests["payments"] == "" {
		t.Errorf("the topics' requests %v, %v", requests, err)
	}
	got.Spec.State = v1alpha1.StateStopped
	if err := destinations.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	// A destination read before the change is stale.
	destination.Spec.IntervalSeconds = 60
	if err := destinations.Update(ctx, destination); !errors.Is(err, ErrDestinationChanged) {
		t.Errorf("updating a stale destination = %v, want ErrDestinationChanged", err)
	}
	// What cannot change, the resource refuses.
	got.Spec.Schema = "OTHER"
	if err := destinations.Update(ctx, got); err == nil || !apierrors.IsInvalid(err) {
		t.Errorf("changing the schema = %v, want it invalid", err)
	}

	// What the console must not do: write the status, read the key, or
	// plant one.
	got, _ = destinations.Get(ctx, "acme", "lake")
	got.Status.PublicKey = "planted"
	if err := console.Status().Update(ctx, got); !apierrors.IsForbidden(err) {
		t.Errorf("the console writing the status = %v, want forbidden", err)
	}
	key := client.ObjectKey{Namespace: "customer-acme", Name: v1alpha1.SnowflakeKeySecretPrefix + "lake"}
	if err := console.Get(ctx, key, &corev1.Secret{}); !apierrors.IsForbidden(err) {
		t.Errorf("the console reading a key Secret = %v, want forbidden", err)
	}
	planted := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
		Type:       v1alpha1.SnowflakeKeySecretType, Immutable: ptr.To(true), Data: map[string][]byte{v1alpha1.SnowflakePrivateKeyKey: []byte("x")},
	}
	if err := refusedByPolicy(t, console, planted); err != nil {
		t.Errorf("the console creating a key Secret = %v, want the admission policy's refusal", err)
	}

	if err := destinations.Delete(ctx, got); err != nil {
		t.Fatal(err)
	}
	if gone, err := destinations.Get(ctx, "acme", "lake"); gone != nil || err != nil {
		t.Errorf("after Delete(), Get() = %+v, %v", gone, err)
	}
	// Deleting a destination that is gone is no error.
	if err := destinations.Delete(ctx, got); err != nil {
		t.Errorf("deleting the destination again = %v", err)
	}
}
