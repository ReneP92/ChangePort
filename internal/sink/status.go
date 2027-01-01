package sink

import (
	"context"
	"slices"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
)

// StatusReporter writes tables' progress into their destinations' status,
// in a namespace. It writes only the tables' entries the destination's
// controller made, and of one it refused only the resync and the row check, so that the two do
// not undo each other's work; the controller works the destination's phase
// out from the tables.
type StatusReporter struct {
	Client    client.Client
	Namespace string
}

// Report adds a table's progress to its entry in the destination's status.
func (s *StatusReporter) Report(ctx context.Context, destination string, progress ...Progress) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var d v1alpha1.SnowflakeDestination
		if err := s.Client.Get(ctx, client.ObjectKey{Namespace: s.Namespace, Name: destination}, &d); err != nil {
			return client.IgnoreNotFound(err)
		}
		changed := false
		for _, p := range progress {
			i := slices.IndexFunc(d.Status.Tables, func(t v1alpha1.DestinationTableStatus) bool {
				return t.Schema == p.Table.Schema && t.Name == p.Table.Name
			})
			if i < 0 || d.Status.Tables[i].State == v1alpha1.TableRefused && !p.resyncOnly && p.RowCheck == nil {
				continue
			}
			changed = apply(&d.Status.Tables[i], p) || changed
		}
		if !changed {
			return nil
		}
		return s.Client.Status().Update(ctx, &d)
	})
}

// apply adds progress to a table's status, and reports whether it changed.
func apply(t *v1alpha1.DestinationTableStatus, progress Progress) bool {
	if progress.RowCheck != nil {
		changed := !equality.Semantic.DeepEqual(t.RowCheck, progress.RowCheck)
		t.RowCheck = progress.RowCheck
		return changed
	}
	if progress.resyncOnly {
		changed := !equality.Semantic.DeepEqual(t.Resync, progress.Resync)
		t.Resync = progress.Resync
		return changed
	}
	before := *t
	t.State, t.Message, t.StoppedAt = progress.State, progress.Message, progress.StoppedAt
	t.RowsMerged += progress.Merged
	if !progress.LatestChangeAt.IsZero() && (t.LatestChangeAt == nil || progress.LatestChangeAt.After(t.LatestChangeAt.Time)) {
		at := metav1.NewTime(progress.LatestChangeAt.UTC())
		t.LatestChangeAt = &at
	}
	return t.State != before.State || t.Message != before.Message || t.RowsMerged != before.RowsMerged || t.LatestChangeAt != before.LatestChangeAt ||
		!equality.Semantic.DeepEqual(t.StoppedAt, before.StoppedAt)
}
