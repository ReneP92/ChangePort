package sink

import (
	"slices"
	"sync"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// Metrics are the sink's metrics (docs/metrics-labels.md), each of a
// destination's table, which VictoriaMetrics labels with the tenant and
// the cluster.
type Metrics struct {
	merged       *prometheus.CounterVec
	latestChange *prometheus.GaugeVec
	caughtUp     *prometheus.GaugeVec
	stopped      *prometheus.GaugeVec
	failures     *prometheus.CounterVec

	mu sync.Mutex
	// tables are the tables with series, by destination.
	tables map[string]map[string]bool
}

// The kinds of failures, by snowflake.Fault.
var faultKinds = map[snowflake.Fault]string{
	snowflake.Transient:  "transient",
	snowflake.Customer:   "customer",
	snowflake.TableFault: "table",
}

// NewMetrics registers the sink's metrics.
func NewMetrics(registry prometheus.Registerer) *Metrics {
	labels := []string{"destination", "table"}
	m := &Metrics{
		merged: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "changeport_sink_rows_merged_total",
			Help: "Rows of the warehouse table the table's changes inserted, updated or marked deleted.",
		}, labels),
		latestChange: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "changeport_sink_latest_change_timestamp_seconds",
			Help: "When the latest change merged into the warehouse table committed in Postgres.",
		}, labels),
		caughtUp: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "changeport_sink_caught_up_timestamp_seconds",
			Help: "When the table last caught up with everything its topic held.",
		}, labels),
		stopped: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "changeport_sink_table_stopped",
			Help: "1 while the table is stopped, with why in the destination's status.",
		}, labels),
		failures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "changeport_sink_failures_total",
			Help: "Failed catch-ups of the table, by kind: transient, tried again; customer, which needs the customer; or table, of a change that cannot land.",
		}, append(labels, "kind")),
		tables: map[string]map[string]bool{},
	}
	registry.MustRegister(m.merged, m.latestChange, m.caughtUp, m.stopped, m.failures)
	return m
}

// observe records a table's progress.
func (m *Metrics) observe(destination string, progress Progress) {
	if m == nil {
		return
	}
	table := progress.Table.String()
	m.track(destination, table)
	m.merged.WithLabelValues(destination, table).Add(float64(progress.Merged))
	if !progress.LatestChangeAt.IsZero() {
		m.latestChange.WithLabelValues(destination, table).Set(float64(progress.LatestChangeAt.UnixNano()) / 1e9)
	}
	stopped := 0.0
	if progress.State == v1alpha1.TableStopped {
		stopped = 1
	}
	m.stopped.WithLabelValues(destination, table).Set(stopped)
	if progress.caughtUp {
		m.caughtUp.WithLabelValues(destination, table).SetToCurrentTime()
	}
}

// failed counts a table's failed catch-up.
func (m *Metrics) failed(destination string, progress Progress, fault snowflake.Fault) {
	if m == nil {
		return
	}
	m.track(destination, progress.Table.String())
	m.failures.WithLabelValues(destination, progress.Table.String(), faultKinds[fault]).Inc()
}

func (m *Metrics) track(destination, table string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.tables[destination] == nil {
		m.tables[destination] = map[string]bool{}
	}
	m.tables[destination][table] = true
}

// keep drops the series of a destination's tables it no longer lands.
func (m *Metrics) keep(destination string, tables []DestinationTable) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for table := range m.tables[destination] {
		if !slices.ContainsFunc(tables, func(t DestinationTable) bool { return t.Table.String() == table }) {
			m.delete(prometheus.Labels{"destination": destination, "table": table})
			delete(m.tables[destination], table)
		}
	}
}

func (m *Metrics) delete(labels prometheus.Labels) {
	for _, vec := range []*prometheus.MetricVec{m.merged.MetricVec, m.latestChange.MetricVec, m.caughtUp.MetricVec, m.stopped.MetricVec, m.failures.MetricVec} {
		vec.DeletePartialMatch(labels)
	}
}

// forget drops a destination's series, once its engine stops.
func (m *Metrics) forget(destination string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.delete(prometheus.Labels{"destination": destination})
	delete(m.tables, destination)
}
