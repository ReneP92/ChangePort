package sink

import (
	"testing"

	"github.com/ReneP92/changeport/api/v1alpha1"
)

// A copy whose rows may have been hidden from the source's role must not
// replace the warehouse table's.
func TestAResyncWaitsForItsCopyToBeVerified(t *testing.T) {
	const key, message = "lake/a1", "The rows are copied, but not verified."
	scan := Scan{State: v1alpha1.SnapshotVerifying, Resyncs: []string{key}, Message: message}
	if scan.done(key) || scan.failed(key) != "" || scan.waiting(key) != message {
		t.Errorf("done %t, failed %q, waiting %q; want it to wait, saying %q", scan.done(key), scan.failed(key), scan.waiting(key), message)
	}
	scan.State = v1alpha1.SnapshotDone
	if !scan.done(key) {
		t.Error("a verified copy is not done")
	}
}
