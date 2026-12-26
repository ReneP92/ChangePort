package console

import (
	"cmp"
	"context"
	"slices"
	"time"

	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/delivery"
	"github.com/ReneP92/changeport/internal/metrics"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// deliveryQueries are what says whether a destination's tables have every
// change of their source.
var deliveryQueries = []metrics.Query{
	metrics.LagMessages, metrics.LagSeconds, metrics.LagCapped, metrics.LagMeasured,
	metrics.SinkCaughtUp, metrics.SinkLandingSince, metrics.SinkFailingSince, metrics.SinkNextCatchUp,
}

// deliveryInputs are what a customer's destinations' tables are judged by,
// besides the destinations and their sources: the metrics, by query, and
// the thresholds of the customer's alerts.
type deliveryInputs struct {
	values     map[metrics.Query][]metrics.Series
	thresholds v1alpha1.AlertSettingsSpec
	now        time.Time
}

// deliveryInputs reads them. What cannot be read is logged and left out, and
// then shows as unknown, as a page is no less useful without it.
func (s *Server) deliveryInputs(ctx context.Context, customerID string) deliveryInputs {
	in := deliveryInputs{thresholds: v1alpha1.DefaultAlertSettings, now: time.Now()}
	if s.alertSettings != nil {
		stored, err := s.alertSettings.Get(ctx, customerID)
		if err != nil {
			s.logger.WarnContext(ctx, "could not read the alert settings to judge destinations by", "customer", customerID, "error", err.Error())
		} else if stored != nil {
			in.thresholds = stored.Spec
		}
	}
	if s.metrics == nil {
		return in
	}
	values := map[metrics.Query][]metrics.Series{}
	for _, q := range deliveryQueries {
		series, err := s.metrics.Instant(ctx, customerID, q, metrics.Filter{}, in.now)
		if err != nil {
			s.logger.WarnContext(ctx, "could not read how far destinations' tables are", "customer", customerID, "query", string(q), "error", err.Error())
			return in
		}
		values[q] = series
	}
	in.values = values
	return in
}

// table is whether a destination's table has every change of its source, nil
// while its own state says that it gets none: the destination is paused or
// being deleted, or the table refused or stopped. source is nil for a custom
// source, or when the source could not be read.
func (in deliveryInputs) table(destination *v1alpha1.SnowflakeDestination, source *v1alpha1.PostgresSource, table cdc.Table) *api.TableDelivery {
	status, _ := statusOf(destination, table)
	if destination.DeletionTimestamp != nil || destination.Spec.State == v1alpha1.StateStopped ||
		status.State == v1alpha1.TableRefused || status.State == v1alpha1.TableStopped {
		return nil
	}
	landed := map[string]string{"destination": destination.Name, "table": table.String()}
	read := map[string]string{
		"consumer_group": provisioning.SinkGroupPrefix + destination.Name, "topic": cdc.SourceTopic(destination.SourceName(), table),
	}
	judged := delivery.Table{
		Now:          in.now,
		Pace:         time.Duration(cmp.Or(destination.Spec.IntervalSeconds, int32(snowflake.DefaultIntervalSeconds))) * time.Second,
		Threshold:    time.Duration(in.thresholds.DestinationBehind.Seconds) * time.Second,
		CaughtUpAt:   in.timeOf(destination, metrics.SinkCaughtUp, landed),
		LandingSince: in.timeOf(destination, metrics.SinkLandingSince, landed),
		Loading:      loading(status, source, table),
	}
	if measuredAt := in.timeOf(destination, metrics.LagMeasured, read); !measuredAt.IsZero() {
		if messages, ok := in.value(metrics.LagMessages, read); ok {
			judged.Lag = &delivery.Lag{Messages: int64(messages), MeasuredAt: measuredAt}
		}
	}
	if !destination.Custom() {
		judged.Source = &delivery.Source{}
		if source != nil && source.Status.Slot != nil {
			judged.Source.CheckedAt = source.Status.Slot.CheckedAt.Time
			if since := source.Status.Slot.BehindSince; since != nil {
				judged.Source.BehindSince = since.Time
			}
			if at := source.Status.Slot.RecoveredAt; at != nil {
				judged.Source.RecoveredAt = at.Time
			}
		}
	}

	out := &api.TableDelivery{
		State:         api.TableDeliveryState(delivery.Judge(judged)),
		CaughtUpAt:    optionalTime(judged.CaughtUpAt),
		LandingSince:  optionalTime(judged.LandingSince),
		NextCatchUpAt: optionalTime(in.timeOf(destination, metrics.SinkNextCatchUp, map[string]string{"destination": destination.Name})),
		FailingSince:  optionalTime(in.timeOf(destination, metrics.SinkFailingSince, landed)),
	}
	if judged.Source != nil {
		out.SourceBehindSince = optionalTime(judged.Source.BehindSince)
	}
	if judged.LagKnown() {
		out.Waiting = ptr.To(judged.Lag.Messages)
		if seconds, ok := in.value(metrics.LagSeconds, read); ok && judged.Lag.Messages > 0 {
			out.OldestSeconds = ptr.To(float32(seconds))
			if capped, _ := in.value(metrics.LagCapped, read); capped == 1 {
				out.OldestCapped = ptr.To(true)
			}
		}
	}
	return out
}

// loading reports whether the table's existing rows are still to come: the
// sink has yet to merge the last of them, or the source to copy them, for the
// first time or for a table that starts in place. A source that failed to
// copy them has yet to as well. source is nil for a custom source, which
// copies nothing, or when it could not be read.
func loading(status v1alpha1.DestinationTableStatus, source *v1alpha1.PostgresSource, table cdc.Table) bool {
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

// value is the value of the query's series with the labels.
func (in deliveryInputs) value(q metrics.Query, labels map[string]string) (float64, bool) {
	for _, series := range in.values[q] {
		matches := len(series.Points) > 0
		for name, want := range labels {
			matches = matches && series.Labels[name] == want
		}
		if matches {
			return value(series), true
		}
	}
	return 0, false
}

// timeOf is the time a series holds, zero without one, or with one of before
// the destination was made, which an earlier destination of its name left.
func (in deliveryInputs) timeOf(destination *v1alpha1.SnowflakeDestination, q metrics.Query, labels map[string]string) time.Time {
	seconds, ok := in.value(q, labels)
	if !ok || seconds <= 0 {
		return time.Time{}
	}
	at := time.Unix(int64(seconds), 0).UTC()
	if at.Before(destination.CreationTimestamp.Time) {
		return time.Time{}
	}
	return at
}

// optionalTime is nil for the zero time.
func optionalTime(at time.Time) *time.Time {
	if at.IsZero() {
		return nil
	}
	return ptr.To(at.UTC())
}
