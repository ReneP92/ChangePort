package delivery

import (
	"slices"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
)

// Loading reports whether the table's existing rows are still to come: the
// sink has yet to merge the last of them, or the source to copy them, for the
// first time or for a table that starts in place. A source that failed to
// copy them has yet to as well. source is nil for a custom source, which
// copies nothing, or when it could not be read.
func Loading(status v1alpha1.DestinationTableStatus, source *v1alpha1.PostgresSource, table cdc.Table) bool {
	if status.State == v1alpha1.TableLoading {
		return true
	}
	if status.Resync != nil && status.Resync.RequestedAt == v1alpha1.ResyncStart && status.Resync.State != v1alpha1.ResyncDone {
		return true
	}
	if source == nil {
		return false
	}
	i := slices.IndexFunc(source.Status.Tables, func(t v1alpha1.TableStatus) bool { return t.Schema == table.Schema && t.Name == table.Name })
	return i < 0 || !source.Status.Tables[i].Copied && source.Status.Tables[i].Snapshot != v1alpha1.SnapshotDone
}
