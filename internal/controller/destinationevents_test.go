package controller

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/events"
)

func TestDestinationEventsRecordWhatChanged(t *testing.T) {
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	d := &DestinationEvents{Now: func() time.Time { return now }}
	destination := func(version, state string, tables ...v1alpha1.DestinationTableStatus) *v1alpha1.SnowflakeDestination {
		return &v1alpha1.SnowflakeDestination{
			ObjectMeta: metav1.ObjectMeta{Namespace: "customer-acme", Name: "warehouse", UID: "u1", ResourceVersion: version},
			Spec:       v1alpha1.SnowflakeDestinationSpec{Source: "app", State: state},
			Status:     v1alpha1.SnowflakeDestinationStatus{Tables: tables},
		}
	}
	table := func(name, state, message string) v1alpha1.DestinationTableStatus {
		return v1alpha1.DestinationTableStatus{Schema: "public", Name: name, WarehouseTable: strings.ToUpper(name), State: state, Message: message}
	}
	finished := metav1.NewTime(now.Add(-time.Minute))
	resynced := table("lines", v1alpha1.TableMerging, "")
	resynced.Resync = &v1alpha1.TableResync{RequestedAt: "2026-12-04T11:00:00Z", Attempt: "A1", State: v1alpha1.ResyncDone, FinishedAt: &finished}
	copying := table("lines", v1alpha1.TableMerging, "")
	copying.Resync = &v1alpha1.TableResync{RequestedAt: "2026-12-04T11:00:00Z", Attempt: "A1", State: v1alpha1.ResyncCopying}

	before := destination("1", "",
		table("orders", v1alpha1.TableCreating, ""), table("items", v1alpha1.TableMerging, ""),
		table("notes", v1alpha1.TableStopped, "Not Avro."), copying, table("audit", v1alpha1.TablePending, ""))
	after := destination("2", v1alpha1.StateStopped,
		table("orders", v1alpha1.TableLoading, ""), table("items", v1alpha1.TableStopped, "The changes do not fit."),
		table("notes", v1alpha1.TableMerging, ""), resynced, table("audit", v1alpha1.TablePending, ""))
	got := map[events.Kind]events.Event{}
	for _, e := range d.changes(before, after) {
		if _, twice := got[e.Kind]; twice {
			t.Errorf("%s recorded twice", e.Kind)
		}
		got[e.Kind] = e
		if e.Tenant != "acme" || e.Destination != "warehouse" || e.Source != "provisioner" || e.ID == "" {
			t.Errorf("%+v", e)
		}
	}
	for kind, want := range map[events.Kind]struct{ table, message string }{
		events.DestinationPaused: {"", "Snowflake destination warehouse was paused."},
		events.TableStarted:      {"public.orders", "Table public.orders started landing in ORDERS of Snowflake destination warehouse."},
		events.TableStopped:      {"public.items", "Table public.items of Snowflake destination warehouse stopped: The changes do not fit."},
		events.TableResumed:      {"public.notes", "Table public.notes of Snowflake destination warehouse catches up again."},
		events.TableResynced:     {"public.lines", "A resync of table public.lines replaced the rows of LINES in Snowflake destination warehouse."},
	} {
		e, ok := got[kind]
		if !ok || e.Table != want.table || e.Message != want.message {
			t.Errorf("%s: %+v, want %+v", kind, e, want)
		}
		if want.table != "" && e.Topic != "app."+want.table {
			t.Errorf("%s names the topic %q", kind, e.Topic)
		}
	}
	if len(got) != 5 {
		t.Errorf("recorded %d events, want 5: %v", len(got), got)
	}
	if !got[events.TableResynced].Time.Equal(finished.Time) || !got[events.TableStopped].Time.Equal(now) {
		t.Errorf("times %v, %v", got[events.TableResynced].Time, got[events.TableStopped].Time)
	}

	// Running again; the same update seen again, or a resync's done
	// status rewritten, records nothing more.
	resumed := after.DeepCopy()
	resumed.ResourceVersion, resumed.Spec.State = "3", v1alpha1.StateRunning
	if e := d.changes(after, resumed); len(e) != 1 || e[0].Kind != events.DestinationResumed {
		t.Errorf("resuming the destination recorded %+v", e)
	}
	if e := d.changes(after, after); len(e) != 0 {
		t.Errorf("the same update recorded %+v", e)
	}
	// A table that landed rows, then waited for a resync, resumes once it
	// merges again.
	waiting, merging := table("orders", v1alpha1.TablePending, ""), table("orders", v1alpha1.TableMerging, "")
	waiting.RowsMerged = 40
	if e := d.changes(destination("4", "", waiting), destination("5", "", merging)); len(e) != 1 || e[0].Kind != events.TableResumed {
		t.Errorf("a table that landed before, merging again, recorded %+v", e)
	}
	// Outside a customer's namespace, nothing is recorded.
	other := resumed.DeepCopy()
	other.Namespace = "default"
	if e := d.changes(after, other); len(e) != 0 {
		t.Errorf("recorded %+v outside a customer's namespace", e)
	}
}

// A custom source's topic is its table, named as the topic, which its
// events name.
func TestDestinationEventsNameACustomSourcesTopic(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	d := &DestinationEvents{Now: func() time.Time { return now }}
	destination := func(version, state string) *v1alpha1.SnowflakeDestination {
		return &v1alpha1.SnowflakeDestination{
			ObjectMeta: metav1.ObjectMeta{Namespace: "customer-acme", Name: "shop-lake", UID: "u1", ResourceVersion: version},
			Spec:       v1alpha1.SnowflakeDestinationSpec{CustomSource: "shop", Topics: []string{"orders.v2"}},
			Status: v1alpha1.SnowflakeDestinationStatus{Tables: []v1alpha1.DestinationTableStatus{
				{Name: "orders.v2", WarehouseTable: "ORDERS_V2", State: state, Message: "The message at partition 1, offset 7 has no key, which its row merges by."},
			}},
		}
	}
	e := d.changes(destination("1", v1alpha1.TableMerging), destination("2", v1alpha1.TableStopped))
	want := "Topic orders.v2 of Snowflake destination shop-lake stopped: The message at partition 1, offset 7 has no key, which its row merges by."
	if len(e) != 1 || e[0].Kind != events.TableStopped || e[0].Table != "orders.v2" || e[0].Topic != "orders.v2" || e[0].Message != want {
		t.Errorf("recorded %+v, want the topic's table stopped", e)
	}
}
