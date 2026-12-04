package controller

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
)

func TestResyncsJoinOnlySnapshotsNeverSignalled(t *testing.T) {
	orders := cdc.Table{Schema: "public", Name: "orders"}
	table := func(snapshot string, signalled bool, resyncs ...string) v1alpha1.TableStatus {
		t := v1alpha1.TableStatus{Schema: "public", Name: "orders", Snapshot: snapshot, Resyncs: resyncs}
		if signalled {
			t.SignalledAt = ptr.To(metav1.NewTime(testNow))
		}
		return t
	}
	for _, c := range []struct {
		name        string
		table       v1alpha1.TableStatus
		outstanding []string
		snapshot    string
		resyncs     []string
		again       bool
	}{
		{"joins a snapshot not yet signalled", table(v1alpha1.SnapshotPending, false), []string{"lake/a1"}, v1alpha1.SnapshotPending, []string{"lake/a1"}, false},
		{"waits while one runs", table(v1alpha1.SnapshotRunning, true, "lake/a1"), []string{"lake/a1", "lake/a2"}, v1alpha1.SnapshotRunning, []string{"lake/a1"}, false},
		{"waits for a snapshot signalled but unanswered", table(v1alpha1.SnapshotPending, true), []string{"lake/a1"}, v1alpha1.SnapshotPending, nil, false},
		// Its sink must see the scan it waited for done.
		{"waits for the attempts a done table served to end", table(v1alpha1.SnapshotDone, false, "lake/a1"), []string{"lake/a1", "shop/b1"}, v1alpha1.SnapshotDone, []string{"lake/a1"}, false},
		{"copies a done table again for those that waited", table(v1alpha1.SnapshotDone, false, "lake/a1"), []string{"lake/a2", "shop/b1"}, v1alpha1.SnapshotPending, []string{"lake/a2", "shop/b1"}, true},
		{"copies a failed table again", table(v1alpha1.SnapshotFailed, false, "lake/a1"), []string{"lake/a2"}, v1alpha1.SnapshotPending, []string{"lake/a2"}, true},
		{"keeps a done snapshot's attempts while outstanding", table(v1alpha1.SnapshotDone, false, "lake/a1"), []string{"lake/a1"}, v1alpha1.SnapshotDone, []string{"lake/a1"}, false},
		{"forgets attempts no longer outstanding", table(v1alpha1.SnapshotDone, false, "lake/a1"), nil, v1alpha1.SnapshotDone, nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			status := &v1alpha1.PostgresSourceStatus{Tables: []v1alpha1.TableStatus{c.table}}
			again := serveResyncs(status, map[cdc.Table][]string{orders: c.outstanding})
			got := status.Tables[0]
			if got.Snapshot != c.snapshot || !slices.Equal(got.Resyncs, c.resyncs) || (len(again) > 0) != c.again {
				t.Errorf("snapshot %s, resyncs %v, again %v; want %s, %v, %v", got.Snapshot, got.Resyncs, again, c.snapshot, c.resyncs, c.again)
			}
		})
	}
}

// resyncingDestination is a destination of the source app whose sink copies
// public.orders again, with the attempt's key lake/<attempt>.
func resyncingDestination(attempt string) *v1alpha1.SnowflakeDestination {
	return &v1alpha1.SnowflakeDestination{
		ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespaceName, Name: "lake"},
		Spec:       v1alpha1.SnowflakeDestinationSpec{Source: "app"},
		Status: v1alpha1.SnowflakeDestinationStatus{Tables: []v1alpha1.DestinationTableStatus{{
			Schema: "public", Name: "orders", State: v1alpha1.TableMerging,
			Resync: &v1alpha1.TableResync{RequestedAt: "2026-10-30T11:00:00Z", Attempt: attempt, State: v1alpha1.ResyncCopying},
		}}},
	}
}

func TestADestinationsResyncCopiesTheTableAgain(t *testing.T) {
	source := handedOver()
	source.Status.Tables = doneTables(source)
	database := &fakeSlots{report: cdc.Report{Results: []cdc.Result{{Check: cdc.Published, Status: cdc.Pass}}}}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source), resyncingDestination("a1"))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots

	reconcileSource(t, r)
	if want := [][]string{{"public.orders"}}; !slices.EqualFunc(snapshots.signals, want, slices.Equal) {
		t.Fatalf("signals = %v, want %v", snapshots.signals, want)
	}
	got := getSource(t, c).Status.Tables[0]
	if got.Snapshot != v1alpha1.SnapshotRunning || got.SignalledAt == nil || !slices.Equal(got.Resyncs, []string{"lake/a1"}) {
		t.Fatalf("orders = %+v, want running for lake/a1", got)
	}

	// Done, it serves the attempt until the sink finishes it.
	snapshots.notifications = []Notification{
		note("STARTED", map[string]string{"data_collections": "public.orders"}),
		note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.orders", "status": "SUCCEEDED", "total_rows_scanned": "1000"}),
	}
	reconcileSource(t, r)
	got = getSource(t, c).Status.Tables[0]
	if got.Snapshot != v1alpha1.SnapshotDone || got.SignalledAt != nil || !slices.Equal(got.Resyncs, []string{"lake/a1"}) {
		t.Fatalf("orders = %+v, want done for lake/a1", got)
	}

	var d v1alpha1.SnowflakeDestination
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: sourcesNamespaceName, Name: "lake"}, &d); err != nil {
		t.Fatal(err)
	}
	d.Status.Tables[0].Resync.State = v1alpha1.ResyncDone
	if err := c.Update(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
	reconcileSource(t, r)
	if got := getSource(t, c).Status.Tables[0]; got.Resyncs != nil || len(snapshots.signals) != 1 {
		t.Errorf("orders = %+v, signals %v; want the attempt forgotten, and no more signals", got, snapshots.signals)
	}
}

// The status says a table is signalled before the signal goes: were that
// write lost, a resync could join a snapshot already copying rows.
func TestNoSignalWithoutTheStatusSayingSo(t *testing.T) {
	source := handedOver()
	database := &fakeSlots{report: cdc.Report{Results: []cdc.Result{{Check: cdc.Published, Status: cdc.Pass}}}}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{}
	r.Snapshots = snapshots
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(_ context.Context, _ client.Client, _ string, obj client.Object, _ ...client.SubResourceUpdateOption) error {
			return apierrors.NewConflict(schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "postgressources"}, obj.GetName(), errors.New("changed"))
		},
	})
	reconcileSource(t, r)
	if len(snapshots.signals) != 0 {
		t.Errorf("signals = %v, want none while the status cannot say so", snapshots.signals)
	}
}

// A snapshot seems unanswered while the notifications cannot be read, but
// may well run: it is not asked for again then.
func TestNoAskingAgainWhileTheNotificationsCannotBeRead(t *testing.T) {
	source := handedOver()
	asked := metav1.NewTime(testNow.Add(-time.Hour))
	source.Status.Tables = doneTables(source)
	source.Status.Tables[0].Snapshot, source.Status.Tables[0].AskedAt, source.Status.Tables[0].SignalledAt = v1alpha1.SnapshotRunning, &asked, &asked
	database := &fakeSlots{report: cdc.Report{Results: []cdc.Result{{Check: cdc.Published, Status: cdc.Pass}}}}
	r, c := newSourceReconciler(t, database, source, sourcesSecret(), runningConnector(source))
	snapshots := &fakeSnapshots{notificationsErr: errors.New("the registry is down")}
	r.Snapshots = snapshots
	reconcileSource(t, r)
	if got := getSource(t, c).Status.Tables[0]; got.Snapshot != v1alpha1.SnapshotRunning || len(snapshots.signals) != 0 {
		t.Errorf("orders = %+v, signals %v; want it left running", got, snapshots.signals)
	}

	snapshots.notificationsErr = nil
	reconcileSource(t, r)
	if want := [][]string{{"public.orders"}}; !slices.EqualFunc(snapshots.signals, want, slices.Equal) {
		t.Errorf("signals = %v, want it asked for again once the notifications are read", snapshots.signals)
	}
}
