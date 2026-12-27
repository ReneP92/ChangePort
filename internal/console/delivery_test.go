package console

import (
	"encoding/json"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/metrics"
)

// A table's delivery puts the sink's schedule, the lag of the destination's
// consumer group and the source's slot together.
func TestATablesDelivery(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	at := func(ago time.Duration) float64 { return float64(now.Add(-ago).Unix()) }
	moment := func(ago time.Duration) *time.Time { return ptr.To(now.Add(-ago)) }
	orders := cdc.Table{Schema: "public", Name: "orders"}
	const group, topic = "changeport.sink.warehouse", "app.public.orders"

	base := func() (deliveryInputs, *v1alpha1.SnowflakeDestination, *v1alpha1.PostgresSource) {
		in := deliveryInputs{thresholds: v1alpha1.DefaultAlertSettings, now: now, values: map[metrics.Query][]metrics.Series{
			metrics.LagMessages: {
				series(9, "consumer_group", "changeport.sink.lake", "topic", topic),
				series(240, "consumer_group", group, "topic", topic),
			},
			metrics.LagSeconds:       {series(250, "consumer_group", group, "topic", topic)},
			metrics.LagCapped:        {series(1, "consumer_group", group, "topic", topic)},
			metrics.LagMeasured:      {series(at(10*time.Second), "consumer_group", group, "topic", topic)},
			metrics.SinkCaughtUp:     {series(at(9*time.Minute), "destination", "warehouse", "table", "public.orders")},
			metrics.SinkLandingSince: {series(at(2*time.Hour), "destination", "warehouse", "table", "public.orders")},
			metrics.SinkFailingSince: {series(at(4*time.Minute), "destination", "warehouse", "table", "public.orders")},
			metrics.SinkNextCatchUp:  {series(at(-6*time.Minute), "destination", "warehouse")},
		}}
		destination := &v1alpha1.SnowflakeDestination{
			ObjectMeta: metav1.ObjectMeta{Name: "warehouse", CreationTimestamp: metav1.NewTime(now.Add(-24 * time.Hour))},
			Spec: v1alpha1.SnowflakeDestinationSpec{
				Source: "app", IntervalSeconds: 900, State: v1alpha1.StateRunning, Tables: []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}},
			},
			Status: v1alpha1.SnowflakeDestinationStatus{Tables: []v1alpha1.DestinationTableStatus{{Schema: "public", Name: "orders", State: v1alpha1.TableMerging}}},
		}
		source := &v1alpha1.PostgresSource{
			ObjectMeta: metav1.ObjectMeta{Name: "app"},
			Status: v1alpha1.PostgresSourceStatus{
				Slot:   &v1alpha1.SlotStatus{CheckedAt: metav1.NewTime(now.Add(-10 * time.Second))},
				Tables: []v1alpha1.TableStatus{{Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotDone}},
			},
		}
		return in, destination, source
	}

	t.Run("changes wait", func(t *testing.T) {
		in, destination, source := base()
		got := in.table(destination, source, orders)
		want := api.TableDelivery{
			State: api.TableDeliveryStateWaiting, Waiting: ptr.To(int64(240)), OldestSeconds: ptr.To(float32(250)), OldestCapped: ptr.To(true),
			CaughtUpAt: moment(9 * time.Minute), LandingSince: moment(2 * time.Hour), NextCatchUpAt: moment(-6 * time.Minute), FailingSince: moment(4 * time.Minute),
		}
		equalDelivery(t, got, want)
	})
	t.Run("the source stopped reading", func(t *testing.T) {
		in, destination, source := base()
		source.Status.Slot.BehindSince = &metav1.Time{Time: now.Add(-7 * time.Minute)}
		got := in.table(destination, source, orders)
		if got == nil || got.State != api.TableDeliveryStateSourceBehind || got.SourceBehindSince == nil || !got.SourceBehindSince.Equal(now.Add(-7*time.Minute)) {
			t.Errorf("the delivery %+v, want it behind its source for 7 minutes", got)
		}
	})
	t.Run("the source reads again since the lag was measured", func(t *testing.T) {
		in, destination, source := base()
		in.values[metrics.LagMessages] = []metrics.Series{series(0, "consumer_group", group, "topic", topic)}
		source.Status.Slot.RecoveredAt = &metav1.Time{Time: now.Add(-5 * time.Second)}
		if got := in.table(destination, source, orders); got.State != api.TableDeliveryStateUnknown {
			t.Errorf("with nothing counted since its source read again, a table is %s, want Unknown", got.State)
		}
	})
	t.Run("streaming", func(t *testing.T) {
		in, destination, source := base()
		destination.Spec.Mode = v1alpha1.ModeStreaming
		in.values[metrics.SinkCaughtUp] = []metrics.Series{series(at(4*time.Second), "destination", "warehouse", "table", "public.orders")}
		in.values[metrics.LagSeconds] = []metrics.Series{series(8, "consumer_group", group, "topic", topic)}
		in.values[metrics.LagCapped], in.values[metrics.SinkFailingSince] = nil, nil
		equalDelivery(t, in.table(destination, source, orders), api.TableDelivery{
			State: api.TableDeliveryStateWaiting, Streaming: ptr.To(true), Waiting: ptr.To(int64(240)), OldestSeconds: ptr.To(float32(8)),
			CaughtUpAt: moment(4 * time.Second), LandingSince: moment(2 * time.Hour),
		})
		in.values[metrics.LagSeconds] = []metrics.Series{series(90, "consumer_group", group, "topic", topic)}
		if got := in.table(destination, source, orders); got.State != api.TableDeliveryStateLate {
			t.Errorf("with a change that waits for 90 seconds, a table is %s, want Late", got.State)
		}
		in.thresholds.DestinationStreamBehind.Seconds = 120
		if got := in.table(destination, source, orders); got.State != api.TableDeliveryStateWaiting {
			t.Errorf("with a threshold of 2 minutes, a table is %s, want Waiting", got.State)
		}
		in.thresholds.DestinationStreamBehind.Seconds = 60
		destination.Status.Tables[0].Resync = &v1alpha1.TableResync{RequestedAt: "2026-12-25T11:00:00Z", State: v1alpha1.ResyncCopying}
		if got := in.table(destination, source, orders); got.State != api.TableDeliveryStateWaiting {
			t.Errorf("being resynced, a table is %s, want Waiting", got.State)
		}
	})
	t.Run("nothing measured", func(t *testing.T) {
		in, destination, source := base()
		in.values = nil
		equalDelivery(t, in.table(destination, source, orders), api.TableDelivery{State: api.TableDeliveryStateStarting})
		in.values = map[metrics.Query][]metrics.Series{metrics.SinkCaughtUp: {series(at(time.Minute), "destination", "warehouse", "table", "public.orders")}}
		equalDelivery(t, in.table(destination, source, orders), api.TableDelivery{State: api.TableDeliveryStateUnknown, CaughtUpAt: moment(time.Minute)})
	})
	t.Run("a measurement too old to count", func(t *testing.T) {
		in, destination, source := base()
		in.values[metrics.LagMeasured] = []metrics.Series{series(at(10*time.Minute), "consumer_group", group, "topic", topic)}
		if got := in.table(destination, source, orders); got.State != api.TableDeliveryStateUnknown || got.Waiting != nil || got.OldestSeconds != nil {
			t.Errorf("the delivery %+v, want it unknown, without a count", got)
		}
	})
	t.Run("the source cannot be read", func(t *testing.T) {
		in, destination, _ := base()
		if got := in.table(destination, nil, orders); got.State != api.TableDeliveryStateUnknown {
			t.Errorf("without its source, a table is %s, want Unknown", got.State)
		}
	})
	// A sink that reached its topic's end has everything only once the
	// table's existing rows are all there.
	for name, c := range map[string]struct {
		change func(*v1alpha1.DestinationTableStatus, *v1alpha1.TableStatus)
		want   api.TableDeliveryState
	}{
		"copied": {func(*v1alpha1.DestinationTableStatus, *v1alpha1.TableStatus) {}, api.TableDeliveryStateUpToDate},
		"the first copy waits": {func(_ *v1alpha1.DestinationTableStatus, s *v1alpha1.TableStatus) {
			s.Snapshot = v1alpha1.SnapshotPending
		}, api.TableDeliveryStateStarting},
		"the first copy runs": {func(_ *v1alpha1.DestinationTableStatus, s *v1alpha1.TableStatus) {
			s.Snapshot = v1alpha1.SnapshotRunning
		}, api.TableDeliveryStateStarting},
		"the first copy failed": {func(_ *v1alpha1.DestinationTableStatus, s *v1alpha1.TableStatus) {
			s.Snapshot = v1alpha1.SnapshotFailed
		}, api.TableDeliveryStateStarting},
		"copied again for a resync": {func(_ *v1alpha1.DestinationTableStatus, s *v1alpha1.TableStatus) {
			s.Snapshot, s.Copied, s.Resyncs = v1alpha1.SnapshotRunning, true, []string{"lake/1"}
		}, api.TableDeliveryStateUpToDate},
		"a resync's copy failed": {func(_ *v1alpha1.DestinationTableStatus, s *v1alpha1.TableStatus) {
			s.Snapshot, s.Copied = v1alpha1.SnapshotFailed, true
		}, api.TableDeliveryStateUpToDate},
		"the last rows of the copy to merge": {func(d *v1alpha1.DestinationTableStatus, _ *v1alpha1.TableStatus) {
			d.State = v1alpha1.TableLoading
		}, api.TableDeliveryStateStarting},
		"a table that starts in place waits for its copy": {func(d *v1alpha1.DestinationTableStatus, s *v1alpha1.TableStatus) {
			d.State, d.Resync = v1alpha1.TablePending, &v1alpha1.TableResync{RequestedAt: v1alpha1.ResyncStart, State: v1alpha1.ResyncCopying}
			s.Snapshot, s.Copied = v1alpha1.SnapshotPending, true
		}, api.TableDeliveryStateStarting},
		"a table that started in place": {func(d *v1alpha1.DestinationTableStatus, _ *v1alpha1.TableStatus) {
			d.Resync = &v1alpha1.TableResync{RequestedAt: v1alpha1.ResyncStart, State: v1alpha1.ResyncDone}
		}, api.TableDeliveryStateUpToDate},
	} {
		t.Run(name, func(t *testing.T) {
			in, destination, source := base()
			in.values[metrics.LagMessages] = []metrics.Series{series(0, "consumer_group", group, "topic", topic)}
			c.change(&destination.Status.Tables[0], &source.Status.Tables[0])
			if got := in.table(destination, source, orders); got == nil || got.State != c.want {
				t.Errorf("the delivery %+v, want %s", got, c.want)
			}
		})
	}
	t.Run("a custom source's topic", func(t *testing.T) {
		in, destination, _ := base()
		destination.Spec.Source, destination.Spec.CustomSource, destination.Spec.Tables, destination.Spec.Topics = "", "shop", nil, []string{"payments"}
		destination.Status.Tables = nil
		in.values[metrics.LagMessages] = []metrics.Series{series(0, "consumer_group", group, "topic", "payments")}
		in.values[metrics.LagMeasured] = []metrics.Series{series(at(10*time.Second), "consumer_group", group, "topic", "payments")}
		in.values[metrics.SinkCaughtUp] = []metrics.Series{series(at(9*time.Minute), "destination", "warehouse", "table", "payments")}
		if got := in.table(destination, nil, cdc.Table{Name: "payments"}); got == nil || got.State != api.TableDeliveryStateUpToDate || got.Waiting == nil || *got.Waiting != 0 {
			t.Errorf("the delivery %+v, want it up to date", got)
		}
	})
	// The metrics store keeps what a deleted destination of the name
	// reported, and Kafka its consumer group.
	t.Run("an earlier destination of the name", func(t *testing.T) {
		in, destination, source := base()
		destination.CreationTimestamp = metav1.NewTime(now.Add(-5 * time.Second))
		in.values[metrics.SinkNextCatchUp] = []metrics.Series{series(at(time.Minute), "destination", "warehouse")}
		equalDelivery(t, in.table(destination, source, orders), api.TableDelivery{State: api.TableDeliveryStateStarting})
	})
	for name, change := range map[string]func(*v1alpha1.SnowflakeDestination){
		"paused":  func(d *v1alpha1.SnowflakeDestination) { d.Spec.State = v1alpha1.StateStopped },
		"deleted": func(d *v1alpha1.SnowflakeDestination) { d.DeletionTimestamp = &metav1.Time{Time: now} },
		"refused": func(d *v1alpha1.SnowflakeDestination) { d.Status.Tables[0].State = v1alpha1.TableRefused },
		"stopped": func(d *v1alpha1.SnowflakeDestination) { d.Status.Tables[0].State = v1alpha1.TableStopped },
	} {
		t.Run(name, func(t *testing.T) {
			in, destination, source := base()
			change(destination)
			if got := in.table(destination, source, orders); got != nil {
				t.Errorf("the delivery %+v, want none, as its own label says why", got)
			}
		})
	}
}

// equalDelivery compares a delivery as the console gets it.
func equalDelivery(t *testing.T, got *api.TableDelivery, want api.TableDelivery) {
	t.Helper()
	gotJSON, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	wantJSON, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("the delivery is\n%s\nwant\n%s", gotJSON, wantJSON)
	}
}
