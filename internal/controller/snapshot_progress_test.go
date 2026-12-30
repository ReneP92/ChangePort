package controller

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
)

func note(kind string, data map[string]string) Notification {
	return Notification{Type: kind, AggregateType: incrementalSnapshot, Data: data}
}

// The notifications of a snapshot of two tables, as Debezium 3.7 sent them
// on kind; orders has three chunks here.
var snapshotOfTwoTables = []Notification{
	{Type: "SKIPPED", AggregateType: "Initial Snapshot"},
	note("STARTED", map[string]string{"data_collections": "public.customers,public.orders"}),
	note("DATA_COLLECTIONS_RESOLVED", map[string]string{"data_collections": "public.customers,public.orders"}),
	note("IN_PROGRESS", map[string]string{"current_collection_in_progress": "public.customers", "chunk_index": "1", "total_chunks": "1", "total_rows": "100"}),
	note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.customers", "total_rows_scanned": "100", "status": "SUCCEEDED"}),
	note("IN_PROGRESS", map[string]string{"current_collection_in_progress": "public.orders", "chunk_index": "1", "total_chunks": "3", "total_rows": "3000"}),
	note("IN_PROGRESS", map[string]string{"current_collection_in_progress": "public.orders", "chunk_index": "2", "total_chunks": "3", "total_rows": "3000"}),
}

func pendingTables(names ...string) []v1alpha1.TableStatus {
	var tables []v1alpha1.TableStatus
	for _, name := range names {
		tables = append(tables, v1alpha1.TableStatus{Schema: "public", Name: name, Snapshot: v1alpha1.SnapshotPending})
	}
	return tables
}

func TestApplyNotifications(t *testing.T) {
	tables := pendingTables("customers", "orders", "notes")
	applyNotifications(tables, snapshotOfTwoTables, testNow)
	want := []v1alpha1.TableStatus{
		{Schema: "public", Name: "customers", Snapshot: v1alpha1.SnapshotVerifying, RowsCopied: 100, RowsEstimated: 100},
		{Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotRunning, RowsCopied: 2048, RowsEstimated: 3000},
		{Schema: "public", Name: "notes", Snapshot: v1alpha1.SnapshotPending},
	}
	if !equality.Semantic.DeepEqual(tables, want) {
		t.Errorf("tables =\n%+v\nwant\n%+v", tables, want)
	}

	// Reading the notifications again changes nothing.
	applyNotifications(tables, snapshotOfTwoTables, testNow)
	if !equality.Semantic.DeepEqual(tables, want) {
		t.Errorf("after reading them again, tables =\n%+v", tables)
	}

	applyNotifications(tables, []Notification{
		note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.orders", "total_rows_scanned": "3017", "status": "SUCCEEDED"}),
		note("COMPLETED", nil),
	}, testNow)
	if tables[1].Snapshot != v1alpha1.SnapshotVerifying || tables[1].RowsCopied != 3017 || tables[1].RowsEstimated != 3017 {
		t.Errorf("orders = %+v, want its 3017 rows copied, to be verified", tables[1])
	}

	// A chunk read twice, as read-only snapshots do while transactions
	// commit: the table's 1000 rows were copied, some twice.
	tables = pendingTables("orders")
	applyNotifications(tables, []Notification{
		note("IN_PROGRESS", map[string]string{"current_collection_in_progress": "public.orders", "chunk_index": "1", "total_rows": "1000"}),
		note("IN_PROGRESS", map[string]string{"current_collection_in_progress": "public.orders", "chunk_index": "1", "total_rows": "1000"}),
		note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.orders", "total_rows": "1000", "total_rows_scanned": "2000", "status": "SUCCEEDED"}),
	}, testNow)
	if tables[0].RowsCopied != 1000 || tables[0].RowsEstimated != 1000 {
		t.Errorf("orders = %+v, want its 1000 rows copied", tables[0])
	}
}

func TestApplyNotificationsOfFailures(t *testing.T) {
	tables := pendingTables("a", "b", "c")
	tables[2].FailedScans = 1
	applyNotifications(tables, []Notification{
		note("STARTED", map[string]string{"data_collections": "public.a,public.b,public.c"}),
		note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.a", "status": "EMPTY", "total_rows_scanned": "0"}),
		note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.b", "status": "NO_PRIMARY_KEY"}),
		note("ABORTED", map[string]string{"data_collections": "public.c"}),
		// Another aggregate's notifications are ignored.
		{Type: "TABLE_SCAN_COMPLETED", AggregateType: "Initial Snapshot", Data: map[string]string{"scanned_collection": "public.c", "status": "SUCCEEDED"}},
	}, testNow)
	for i, want := range []struct{ state, message string }{
		{v1alpha1.SnapshotVerifying, ""},
		{v1alpha1.SnapshotFailed, "The table has no primary key, which the snapshot copies by."},
		{v1alpha1.SnapshotFailed, "The snapshot was aborted."},
	} {
		if tables[i].Snapshot != want.state || tables[i].Message != want.message || tables[i].FailedScans != 0 {
			t.Errorf("%s = %s %q, want %s %q", tables[i].Name, tables[i].Snapshot, tables[i].Message, want.state, want.message)
		}
	}
}

func TestSyncTables(t *testing.T) {
	source := newSource()
	source.Spec.Tables = []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}, {Schema: "public", Name: "invoices"}}
	status := &v1alpha1.PostgresSourceStatus{Tables: []v1alpha1.TableStatus{
		{Schema: "public", Name: "orders", Topic: "app.public.orders", Snapshot: v1alpha1.SnapshotDone, RowsCopied: 10},
		{Schema: "Sales", Name: "Order Lines", Topic: "app.Sales.Order_Lines", Snapshot: v1alpha1.SnapshotDone},
	}}
	syncTables(source, status)
	want := []v1alpha1.TableStatus{
		{Schema: "public", Name: "orders", Topic: "app.public.orders", Snapshot: v1alpha1.SnapshotDone, RowsCopied: 10},
		{Schema: "public", Name: "invoices", Topic: "app.public.invoices", Snapshot: v1alpha1.SnapshotPending},
	}
	if !equality.Semantic.DeepEqual(status.Tables, want) {
		t.Errorf("tables = %+v, want %+v", status.Tables, want)
	}
}

// A scan asked for twice may run twice, the first signal late rather than
// lost: the table stays signalled for a while after the first finishes, so
// no resync joins the next snapshot while the second may start.
func TestAScanAskedForTwiceStaysSignalledAWhile(t *testing.T) {
	tables := []v1alpha1.TableStatus{{
		Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotRunning, AskedAgain: true,
		SignalledAt: ptr.To(metav1.NewTime(testNow.Add(-10 * time.Minute))),
	}}
	completed := []Notification{note("TABLE_SCAN_COMPLETED", map[string]string{"scanned_collection": "public.orders", "status": "SUCCEEDED"})}
	applyNotifications(tables, completed, testNow)
	if tables[0].SignalledAt == nil || !tables[0].SignalledAt.Time.Equal(testNow) || tables[0].AskedAgain {
		t.Fatalf("after the first scan, %+v", tables[0])
	}
	tables[0].Snapshot = v1alpha1.SnapshotDone
	settle(tables, testNow.Add(4*time.Minute))
	if tables[0].SignalledAt == nil {
		t.Error("settled before a late signal would have started a scan")
	}
	settle(tables, testNow.Add(5*time.Minute))
	if tables[0].SignalledAt != nil {
		t.Error("still signalled once a late signal would have started a scan")
	}
	// Asked for once, the scan's end settles it at once.
	tables[0].SignalledAt = ptr.To(metav1.NewTime(testNow))
	applyNotifications(tables, completed, testNow)
	if tables[0].SignalledAt != nil {
		t.Errorf("a scan asked for once, finished, is still signalled: %+v", tables[0])
	}
}

// A table was copied once its first snapshot succeeded, and stays so while,
// and if not, a resync copies it again.
func TestATableStaysCopiedOnceASnapshotSucceeded(t *testing.T) {
	scanned := func(status string) []Notification {
		return []Notification{{AggregateType: incrementalSnapshot, Type: "TABLE_SCAN_COMPLETED", Data: map[string]string{
			"scanned_collection": "public.orders", "status": status,
		}}}
	}
	orders := cdc.Table{Schema: "public", Name: "orders"}
	status := v1alpha1.PostgresSourceStatus{Tables: []v1alpha1.TableStatus{{Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotPending}}}
	table := &status.Tables[0]

	applyNotifications(status.Tables, scanned("SKIPPED"), time.Now())
	if table.Snapshot != v1alpha1.SnapshotFailed || table.Copied {
		t.Errorf("after its first copy failed, the table is %+v, want it not copied", *table)
	}
	applyNotifications(status.Tables, scanned("SUCCEEDED"), time.Now())
	if table.Snapshot != v1alpha1.SnapshotVerifying || table.Copied {
		t.Errorf("after a copy ended, the table is %+v, want it copied only once that is verified", *table)
	}

	// Done before the status said so, as by an earlier version.
	table.Snapshot = v1alpha1.SnapshotDone
	serveResyncs(&status, map[cdc.Table][]string{orders: {"lake/1"}})
	if table.Snapshot != v1alpha1.SnapshotPending || !table.Copied {
		t.Errorf("as a resync copies it again, the table is %+v, want it copied still", *table)
	}
	applyNotifications(status.Tables, scanned("SKIPPED"), time.Now())
	if table.Snapshot != v1alpha1.SnapshotFailed || !table.Copied {
		t.Errorf("after the resync's copy failed, the table is %+v, want it copied still", *table)
	}
}
