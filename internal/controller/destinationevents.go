package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/events"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// DestinationEvents records for the timeline (docs/timeline.md) when a
// Snowflake destination's tables start, stop, resume and are resynced, as
// their status says, and when the destination is paused and set running
// again. It compares each update of a destination with the one before, so
// what changed while the provisioner did not run goes unrecorded.
type DestinationEvents struct {
	Recorder EventRecorder
	// Now is the time, time.Now unless a test sets it.
	Now func() time.Time
}

// SetupWithManager registers it with mgr. It records as the manager's cache
// sees each update; there is nothing to reconcile.
func (d *DestinationEvents) SetupWithManager(mgr ctrl.Manager) error {
	if d.Now == nil {
		d.Now = time.Now
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("destination-events").
		For(&v1alpha1.SnowflakeDestination{}, builder.WithPredicates(predicate.Funcs{
			CreateFunc:  func(event.CreateEvent) bool { return false },
			DeleteFunc:  func(event.DeleteEvent) bool { return false },
			GenericFunc: func(event.GenericEvent) bool { return false },
			UpdateFunc: func(e event.UpdateEvent) bool {
				before, ok1 := e.ObjectOld.(*v1alpha1.SnowflakeDestination)
				after, ok2 := e.ObjectNew.(*v1alpha1.SnowflakeDestination)
				if ok1 && ok2 {
					d.Recorder.Record(d.changes(before, after)...)
				}
				return false
			},
		})).
		Complete(reconcileFunc(func(context.Context, ctrl.Request) (ctrl.Result, error) { return ctrl.Result{}, nil }))
}

// changes are the events of a destination's update.
func (d *DestinationEvents) changes(before, after *v1alpha1.SnowflakeDestination) []events.Event {
	tenant, ok := strings.CutPrefix(after.Namespace, provisioning.NamespacePrefix)
	if !ok || before.ResourceVersion == after.ResourceVersion {
		return nil
	}
	now := d.Now()
	var changes []events.Event
	record := func(kind events.Kind, table string, topic string, at time.Time, message string) {
		changes = append(changes, events.Event{
			// An update seen twice, as after the cache restarts, records
			// once.
			ID:   fmt.Sprintf("destination-%s-%s-%s-%s", after.UID, after.ResourceVersion, kind, table),
			Time: at, Tenant: tenant, Kind: kind, Message: message,
			Destination: after.Name, Table: table, Topic: topic, Source: "provisioner",
		})
	}

	beforeState, afterState := stateOf(before), stateOf(after)
	switch {
	case beforeState != v1alpha1.StateStopped && afterState == v1alpha1.StateStopped:
		record(events.DestinationPaused, "", "", now, fmt.Sprintf("Snowflake destination %s was paused.", after.Name))
	case beforeState == v1alpha1.StateStopped && afterState != v1alpha1.StateStopped:
		record(events.DestinationResumed, "", "", now, fmt.Sprintf("Snowflake destination %s runs again.", after.Name))
	}

	was := map[string]v1alpha1.DestinationTableStatus{}
	for _, t := range before.Status.Tables {
		was[cdc.Table{Schema: t.Schema, Name: t.Name}.String()] = t
	}
	for _, t := range after.Status.Tables {
		table := cdc.Table{Schema: t.Schema, Name: t.Name}
		name, topic := table.String(), cdc.SourceTopic(after.SourceName(), table)
		noun := capitalizeFirst(snowflake.Noun(table))
		old := was[name]
		into := t.WarehouseTable
		if into == "" {
			into = "its warehouse table"
		}
		// A table that landed rows before, and stopped, was refused or
		// waited for a resync since, resumes rather than starts.
		landed := old.RowsMerged > 0 || old.LatestChangeAt != nil || old.State == v1alpha1.TableStopped
		switch {
		case catchingUp(t.State) && !catchingUp(old.State) && !landed:
			record(events.TableStarted, name, topic, now, fmt.Sprintf("%s started landing in %s of Snowflake destination %s.", noun, into, after.Name))
		case catchingUp(t.State) && !catchingUp(old.State):
			record(events.TableResumed, name, topic, now, fmt.Sprintf("%s of Snowflake destination %s catches up again.", noun, after.Name))
		case t.State == v1alpha1.TableStopped && old.State != v1alpha1.TableStopped:
			message := fmt.Sprintf("%s of Snowflake destination %s stopped.", noun, after.Name)
			if t.Message != "" {
				message = fmt.Sprintf("%s of Snowflake destination %s stopped: %s", noun, after.Name, t.Message)
			}
			record(events.TableStopped, name, topic, now, message)
		}
		if resynced(t.Resync) && (!resynced(old.Resync) || old.Resync.Attempt != t.Resync.Attempt) {
			at := now
			if t.Resync.FinishedAt != nil {
				at = t.Resync.FinishedAt.Time
			}
			record(events.TableResynced, name, topic, at, fmt.Sprintf("A resync of %s replaced the rows of %s in Snowflake destination %s.", snowflake.Noun(table), into, after.Name))
		}
	}
	return changes
}

// stateOf is a destination's state, Running unless it says otherwise.
func stateOf(d *v1alpha1.SnowflakeDestination) string {
	if d.Spec.State == "" {
		return v1alpha1.StateRunning
	}
	return d.Spec.State
}

// catchingUp reports whether a table's rows land: it loads or merges.
func catchingUp(state string) bool {
	return state == v1alpha1.TableLoading || state == v1alpha1.TableMerging
}

func resynced(r *v1alpha1.TableResync) bool { return r != nil && r.State == v1alpha1.ResyncDone }
