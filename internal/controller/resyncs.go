package controller

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
)

// resyncKey names a destination's resync attempt of a table to the source,
// as TableStatus.Resyncs holds it.
func resyncKey(destination, attempt string) string { return destination + "/" + attempt }

// destinationResyncs are the resync attempts a destination's sink has copying,
// each with the key the source's snapshot of its table serves, by table: the
// sink reports an attempt copying only once its start is recorded in
// Snowflake, so a snapshot signalled after this read starts after it
// (docs/snowflake.md, Resyncing a table).
func destinationResyncs(d *v1alpha1.SnowflakeDestination) map[cdc.Table][]string {
	keys := map[cdc.Table][]string{}
	for _, t := range d.Status.Tables {
		if t.Resync != nil && t.Resync.State == v1alpha1.ResyncCopying && t.Resync.Attempt != "" {
			table := cdc.Table{Schema: t.Schema, Name: t.Name}
			keys[table] = append(keys[table], resyncKey(d.Name, t.Resync.Attempt))
		}
	}
	return keys
}

// outstandingResyncs are the resync attempts of the source's destinations
// that its snapshots serve, by table.
func (r *PostgresSourceReconciler) outstandingResyncs(ctx context.Context, source *v1alpha1.PostgresSource) (map[cdc.Table][]string, error) {
	var destinations v1alpha1.SnowflakeDestinationList
	if err := r.Client.List(ctx, &destinations, client.InNamespace(source.Namespace)); err != nil {
		return nil, fmt.Errorf("list the destinations: %w", err)
	}
	outstanding := map[cdc.Table][]string{}
	for i := range destinations.Items {
		d := &destinations.Items[i]
		if d.Spec.Source != source.Name || !d.DeletionTimestamp.IsZero() {
			continue
		}
		for table, keys := range destinationResyncs(d) {
			outstanding[table] = append(outstanding[table], keys...)
		}
	}
	return outstanding, nil
}

// serveResyncs gives each table's outstanding resync attempts a snapshot.
// An attempt joins only a snapshot never signalled, as one signalled may
// already have copied rows before the attempt started, and Debezium's
// notifications cannot say which signal a scan answers; otherwise it waits
// for the table's scan to finish and for the attempts it served to end, as
// their sinks must see it done, and then the table is copied again for the
// attempts that waited. Attempts no longer outstanding, such as those a
// destination's sink finished, are forgotten. The tables copied again are
// returned, for the controller to forget their signals.
func serveResyncs(status *v1alpha1.PostgresSourceStatus, outstanding map[cdc.Table][]string) []cdc.Table {
	var again []cdc.Table
	for i := range status.Tables {
		t := &status.Tables[i]
		keys := outstanding[cdc.Table{Schema: t.Schema, Name: t.Name}]
		t.Resyncs = slices.DeleteFunc(t.Resyncs, func(key string) bool { return !slices.Contains(keys, key) })
		var waiting []string
		for _, key := range keys {
			if !slices.Contains(t.Resyncs, key) {
				waiting = append(waiting, key)
			}
		}
		if len(t.Resyncs) == 0 {
			t.Resyncs = nil
		}
		if len(waiting) == 0 || t.SignalledAt != nil {
			continue
		}
		switch t.Snapshot {
		case v1alpha1.SnapshotPending:
			t.Resyncs = append(t.Resyncs, waiting...)
		case v1alpha1.SnapshotDone, v1alpha1.SnapshotFailed:
			if len(t.Resyncs) > 0 {
				continue
			}
			t.Copied = t.Copied || t.Snapshot == v1alpha1.SnapshotDone
			t.Snapshot, t.Resyncs, t.RowsCopied, t.RowsEstimated, t.AskedAt, t.AskedAgain = v1alpha1.SnapshotPending, waiting, 0, 0, nil, false
			t.Message = "Copying the table again, for a Snowflake destination's resync."
			again = append(again, cdc.Table{Schema: t.Schema, Name: t.Name})
		}
	}
	return again
}

// resyncSource enqueues a destination's source, in its namespace.
func resyncSource(_ context.Context, object client.Object) []ctrl.Request {
	d, ok := object.(*v1alpha1.SnowflakeDestination)
	if !ok || d.Custom() {
		return nil
	}
	return []ctrl.Request{{NamespacedName: types.NamespacedName{Namespace: d.Namespace, Name: d.Spec.Source}}}
}

// resyncsChanged lets through the changes of a destination that change its
// resync attempts, and not the sink's progress reports, which are many.
var resyncsChanged = predicate.Funcs{
	CreateFunc:  func(e event.CreateEvent) bool { return hasResyncs(e.Object) },
	DeleteFunc:  func(e event.DeleteEvent) bool { return hasResyncs(e.Object) },
	GenericFunc: func(event.GenericEvent) bool { return false },
	UpdateFunc: func(e event.UpdateEvent) bool {
		old, okOld := e.ObjectOld.(*v1alpha1.SnowflakeDestination)
		updated, okNew := e.ObjectNew.(*v1alpha1.SnowflakeDestination)
		if !okOld || !okNew {
			return false
		}
		return !sameResyncs(destinationResyncs(old), destinationResyncs(updated))
	},
}

func hasResyncs(object client.Object) bool {
	d, ok := object.(*v1alpha1.SnowflakeDestination)
	return ok && len(destinationResyncs(d)) > 0
}

func sameResyncs(a, b map[cdc.Table][]string) bool {
	if len(a) != len(b) {
		return false
	}
	for table, keys := range a {
		if !slices.Equal(keys, b[table]) {
			return false
		}
	}
	return true
}
