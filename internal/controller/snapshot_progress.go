package controller

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/provisioning"
)

// incrementalSnapshot is the aggregate type of Debezium's notifications about
// incremental snapshots.
const incrementalSnapshot = "Incremental Snapshot"

// syncTables keeps the status's tables in step with the spec's: a table
// added to the spec waits for its snapshot, and a table removed from it
// leaves the status. Its topic stays, as an ordinary topic.
func syncTables(source *v1alpha1.PostgresSource, status *v1alpha1.PostgresSourceStatus) {
	var tables []v1alpha1.TableStatus
	for _, table := range source.Spec.Tables {
		i := slices.IndexFunc(status.Tables, func(t v1alpha1.TableStatus) bool { return t.Schema == table.Schema && t.Name == table.Name })
		if i >= 0 {
			tables = append(tables, status.Tables[i])
			continue
		}
		tables = append(tables, v1alpha1.TableStatus{
			Schema: table.Schema, Name: table.Name, Snapshot: v1alpha1.SnapshotPending,
			Topic: cdc.TopicName(source.Name, cdc.Table{Schema: table.Schema, Name: table.Name}),
		})
	}
	status.Tables = tables
}

// applyNotifications folds Debezium's notifications into the tables'
// snapshot states, and returns the tables whose scan failed and is to be
// asked for again. The status keeps how far they were read with the states
// they set, so that none counts twice.
func applyNotifications(tables []v1alpha1.TableStatus, notifications []Notification, now time.Time) []cdc.Table {
	var again []cdc.Table
	table := func(collection string) *v1alpha1.TableStatus {
		for i := range tables {
			if tables[i].Schema+"."+tables[i].Name == collection {
				return &tables[i]
			}
		}
		return nil
	}
	number := func(data map[string]string, key string) int64 {
		n, _ := strconv.ParseInt(data[key], 10, 64)
		return n
	}
	for _, n := range notifications {
		if n.AggregateType != incrementalSnapshot {
			continue
		}
		switch n.Type {
		case "STARTED":
			for collection := range strings.SplitSeq(n.Data["data_collections"], ",") {
				if t := table(collection); t != nil && t.Snapshot != v1alpha1.SnapshotDone {
					t.Snapshot, t.RowsCopied, t.Message, t.AskedAt = v1alpha1.SnapshotRunning, 0, "", nil
				}
			}
		case "IN_PROGRESS":
			if t := table(n.Data["current_collection_in_progress"]); t != nil {
				t.Snapshot, t.Message, t.AskedAt = v1alpha1.SnapshotRunning, "", nil
				t.RowsEstimated = number(n.Data, "total_rows")
				// A chunk holds up to SnapshotChunkSize rows; the last one is
				// counted when the table is done.
				t.RowsCopied = min(number(n.Data, "chunk_index")*provisioning.SnapshotChunkSize, t.RowsEstimated)
			}
		case "TABLE_SCAN_COMPLETED":
			t := table(n.Data["scanned_collection"])
			if t == nil {
				continue
			}
			t.AskedAt = nil
			finished(t, now)
			switch status := n.Data["status"]; status {
			case "SUCCEEDED", "EMPTY":
				// A read-only snapshot reads a chunk again while transactions
				// commit during it, so it may scan a row more than once:
				// rows arrive at least once. The rows copied are the table's.
				t.Message, t.FailedScans = "", 0
				if t.Snapshot != v1alpha1.SnapshotDone {
					t.Snapshot = v1alpha1.SnapshotVerifying
				}
				t.RowsCopied = number(n.Data, "total_rows_scanned")
				if _, ok := n.Data["total_rows"]; ok {
					t.RowsEstimated = number(n.Data, "total_rows")
					t.RowsCopied = min(t.RowsCopied, t.RowsEstimated)
				}
				t.RowsEstimated = max(t.RowsEstimated, t.RowsCopied)
			case scanException:
				if t.FailedScans++; t.FailedScans < scanTries {
					t.Snapshot, t.RowsCopied, t.AskedAgain = v1alpha1.SnapshotPending, 0, true
					t.Message = "Copying the table failed, so Changeport starts the copy again."
					again = append(again, cdc.Table{Schema: t.Schema, Name: t.Name})
					continue
				}
				t.Snapshot, t.Message, t.FailedScans = v1alpha1.SnapshotFailed, scanFailure(status), 0
			default:
				t.Snapshot, t.Message, t.FailedScans = v1alpha1.SnapshotFailed, scanFailure(status), 0
			}
		case "ABORTED":
			for collection := range strings.SplitSeq(n.Data["data_collections"], ",") {
				if t := table(collection); t != nil && t.Snapshot == v1alpha1.SnapshotRunning {
					t.Snapshot, t.Message, t.FailedScans = v1alpha1.SnapshotFailed, "The snapshot was aborted.", 0
					finished(t, now)
				}
			}
		}
	}
	return again
}

// scanFailed reports whether a scan broke off, which may leave rows it had
// read in the connector's task.
func scanFailed(notifications []Notification) bool {
	return slices.ContainsFunc(notifications, func(n Notification) bool {
		return n.AggregateType == incrementalSnapshot && n.Type == "TABLE_SCAN_COMPLETED" && n.Data["status"] == scanException
	})
}

const (
	// scanException is Debezium's status of a scan that failed for any
	// reason but the table itself: the database refused it, the connection
	// broke, or Debezium's own threads raced (docs/cdc.md, Snapshots).
	scanException = "SQL_EXCEPTION"
	// scanTries is how many scans of a table may fail so before its
	// snapshot has.
	scanTries = 3
)

// scanFailure explains why Debezium could not copy a table.
func scanFailure(status string) string {
	switch status {
	case "NO_PRIMARY_KEY":
		return "The table has no primary key, which the snapshot copies by."
	case scanException:
		return fmt.Sprintf("The connector could not read the table in %d tries. Check that the role may read it.", scanTries)
	case "UNKNOWN_SCHEMA":
		return "The connector does not know the table. Check that it is in the publication."
	case "SKIPPED":
		return "The connector skipped the table."
	default:
		return "The snapshot failed: " + status + "."
	}
}

// snapshotting counts the tables whose snapshot is pending, running or to be
// verified.
func snapshotting(tables []v1alpha1.TableStatus) int {
	count := 0
	for _, t := range tables {
		switch t.Snapshot {
		case v1alpha1.SnapshotPending, v1alpha1.SnapshotRunning, v1alpha1.SnapshotVerifying:
			count++
		}
	}
	return count
}

// finished notes that a table's scan finished: no other runs then, unless
// the table was asked for again, as an earlier signal, late rather than
// lost, may yet start one. Then the table stays signalled from now until
// settled says otherwise.
func finished(t *v1alpha1.TableStatus, now time.Time) {
	if t.AskedAgain {
		t.SignalledAt, t.AskedAgain = ptr.To(metav1.NewTime(now)), false
		return
	}
	t.SignalledAt = nil
}

// settle forgets that the finished tables were signalled once
// unansweredAfter has passed since their scan finished, with the
// notifications read meanwhile: by then a late signal would have started a
// scan, which Debezium answers at once.
func settle(tables []v1alpha1.TableStatus, now time.Time) {
	for i := range tables {
		t := &tables[i]
		finished := t.Snapshot == v1alpha1.SnapshotVerifying || t.Snapshot == v1alpha1.SnapshotDone || t.Snapshot == v1alpha1.SnapshotFailed
		if finished && t.SignalledAt != nil && now.Sub(t.SignalledAt.Time) >= unansweredAfter {
			t.SignalledAt = nil
		}
	}
}
