package sink

import (
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
)

// Metrics are the sink's metrics (docs/metrics-labels.md), each of a
// destination's table, which VictoriaMetrics labels with the tenant and
// the cluster.
type Metrics struct {
	merged        *prometheus.CounterVec
	batches       *prometheus.CounterVec
	bytes         *prometheus.CounterVec
	batchDuration *prometheus.HistogramVec
	latestChange  *prometheus.GaugeVec
	caughtUp      *prometheus.GaugeVec
	stopped       *prometheus.GaugeVec
	failures      *prometheus.CounterVec
	failingSince  *prometheus.GaugeVec
	landingSince  *prometheus.GaugeVec
	tableTopic    *prometheus.GaugeVec
	// interval is each destination's pace, and nextCatchUp when its tables
	// next catch up.
	interval, nextCatchUp *prometheus.GaugeVec

	mu sync.Mutex
	// tables are the tables with series, by destination.
	tables map[string]map[string]bool
	// failing are the tables whose catch-ups fail on what is tried again,
	// by destination and table.
	failing map[[2]string]bool
}

// kindChange is the kind of failure of a change the sink cannot read or
// land, besides snowflake.Kind's.
const kindChange = "change"

// NewMetrics registers the sink's metrics.
func NewMetrics(registry prometheus.Registerer) *Metrics {
	labels := []string{"destination", "table"}
	m := &Metrics{
		merged: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "changeport_sink_rows_merged_total",
			Help: "Rows of the warehouse table the table's changes inserted, updated or marked deleted.",
		}, labels),
		batches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "changeport_sink_batches_merged_total",
			Help: "Batches of the table's changes merged into the warehouse table, each in a transaction.",
		}, labels),
		bytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "changeport_sink_bytes_merged_total",
			Help: "Bytes of the table's change messages, keys and values as the topic holds them, in the batches merged.",
		}, labels),
		batchDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "changeport_sink_batch_duration_seconds",
			Help:    "How long a batch of the table's changes took to load into Snowflake and merge into the warehouse table.",
			Buckets: []float64{1, 2.5, 5, 10, 30, 60, 120, 300, 600},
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
			Help: "Failed catch-ups of the table, by kind: transient, tried again; authentication, account, privileges or warehouse_suspended, which need the customer; schema_change or change, of a change that cannot land.",
		}, append(labels, "kind")),
		failingSince: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "changeport_sink_failing_since_timestamp_seconds",
			Help: "When the table's catch-ups began failing on errors the sink tries again; absent while they do not, or the table is stopped.",
		}, labels),
		landingSince: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "changeport_sink_landing_since_timestamp_seconds",
			Help: "When the sink began landing the table: its start, or when the destination added the table since.",
		}, labels),
		interval: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "changeport_sink_interval_seconds",
			Help: "How often the destination's tables catch up, its pace; 0 while they stream.",
		}, []string{"destination"}),
		tableTopic: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "changeport_sink_table_topic",
			Help: "1 for each table the destination lands, with the topic its changes come from.",
		}, []string{"destination", "table", "topic"}),
		nextCatchUp: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "changeport_sink_next_catch_up_timestamp_seconds",
			Help: "When the destination's tables next catch up, as set after the last time; in the past while they do, and absent while they stream.",
		}, []string{"destination"}),
		tables:  map[string]map[string]bool{},
		failing: map[[2]string]bool{},
	}
	registry.MustRegister(m.merged, m.batches, m.bytes, m.batchDuration, m.latestChange, m.caughtUp, m.stopped, m.failures,
		m.failingSince, m.landingSince, m.tableTopic, m.interval, m.nextCatchUp)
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
		m.recovered(destination, table)
	}
	m.stopped.WithLabelValues(destination, table).Set(stopped)
	if progress.caughtUp {
		m.caughtUp.WithLabelValues(destination, table).SetToCurrentTime()
		m.recovered(destination, table)
	}
}

// upToDate records that tables have everything their topics hold, though
// they did not catch up just now, as nothing arrived.
func (m *Metrics) upToDate(destination string, tables []cdc.Table) {
	if m == nil {
		return
	}
	for _, table := range tables {
		m.track(destination, table.String())
		m.caughtUp.WithLabelValues(destination, table.String()).SetToCurrentTime()
	}
}

// batch records a batch merged into a table's warehouse table.
func (m *Metrics) batch(destination, table string, bytes int64, took time.Duration) {
	if m == nil {
		return
	}
	m.track(destination, table)
	m.batches.WithLabelValues(destination, table).Inc()
	m.bytes.WithLabelValues(destination, table).Add(float64(bytes))
	m.batchDuration.WithLabelValues(destination, table).Observe(took.Seconds())
}

// failed counts a table's failed catch-up, by its kind, and notes when its
// catch-ups began failing, unless the failure stopped it.
func (m *Metrics) failed(destination, table, kind string, stopped bool) {
	if m == nil {
		return
	}
	m.track(destination, table)
	m.failures.WithLabelValues(destination, table, kind).Inc()
	if stopped {
		m.recovered(destination, table)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := [2]string{destination, table}
	if !m.failing[key] {
		m.failing[key] = true
		m.failingSince.WithLabelValues(destination, table).SetToCurrentTime()
	}
}

// recovered notes that a table's catch-ups no longer fail on what is tried
// again: it caught up, or stopped.
func (m *Metrics) recovered(destination, table string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.failing, [2]string{destination, table})
	m.failingSince.DeleteLabelValues(destination, table)
}

// pace records how often a destination's tables catch up.
func (m *Metrics) pace(destination string, interval time.Duration) {
	if m == nil {
		return
	}
	m.interval.WithLabelValues(destination).Set(interval.Seconds())
}

// due records when a destination's tables next catch up.
func (m *Metrics) due(destination string, next time.Time) {
	if m == nil {
		return
	}
	m.nextCatchUp.WithLabelValues(destination).Set(float64(next.Unix()))
}

// streaming records that a destination's tables catch up as their changes
// arrive, at no pace.
func (m *Metrics) streaming(destination string) {
	if m == nil {
		return
	}
	m.interval.WithLabelValues(destination).Set(0)
	m.nextCatchUp.DeleteLabelValues(destination)
}

func (m *Metrics) track(destination, table string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.tables[destination] == nil {
		m.tables[destination] = map[string]bool{}
	}
	m.tables[destination][table] = true
}

// keep drops the series of a destination's tables it no longer lands, as
// those refused that only resync, and gives those it lands a stopped series
// from the start, as their status has them, which tells the alerts which
// tables the destination lands, from which topics, and when it began
// landing them.
func (m *Metrics) keep(d Destination) {
	if m == nil {
		return
	}
	destination := d.Name
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.tables[destination] == nil {
		m.tables[destination] = map[string]bool{}
	}
	for _, t := range d.Tables {
		if t.CopyOnly {
			continue
		}
		table := t.Table.String()
		m.tableTopic.WithLabelValues(destination, table, d.topic(t)).Set(1)
		if m.tables[destination][table] {
			continue
		}
		// As its status says, until a catch-up says otherwise.
		stopped := 0.0
		if t.Stopped {
			stopped = 1
		}
		m.stopped.WithLabelValues(destination, table).Set(stopped)
		m.landingSince.WithLabelValues(destination, table).SetToCurrentTime()
		m.tables[destination][table] = true
	}
	for table := range m.tables[destination] {
		if !slices.ContainsFunc(d.Tables, func(t DestinationTable) bool { return t.Table.String() == table && !t.CopyOnly }) {
			m.delete(prometheus.Labels{"destination": destination, "table": table})
			delete(m.tables[destination], table)
		}
	}
}

func (m *Metrics) delete(labels prometheus.Labels) {
	for _, vec := range []*prometheus.MetricVec{
		m.merged.MetricVec, m.batches.MetricVec, m.bytes.MetricVec, m.batchDuration.MetricVec,
		m.latestChange.MetricVec, m.caughtUp.MetricVec, m.stopped.MetricVec, m.failures.MetricVec,
		m.failingSince.MetricVec, m.landingSince.MetricVec, m.tableTopic.MetricVec,
	} {
		vec.DeletePartialMatch(labels)
	}
	for key := range m.failing {
		if key[0] == labels["destination"] && (labels["table"] == "" || key[1] == labels["table"]) {
			delete(m.failing, key)
		}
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
	m.interval.DeleteLabelValues(destination)
	m.nextCatchUp.DeleteLabelValues(destination)
	delete(m.tables, destination)
}
