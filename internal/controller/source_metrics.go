package controller

import (
	"slices"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/schemaregistry"
)

// The metrics of the Postgres CDC sources, by tenant and source, which the
// source controller exports and the alerts of
// deploy/base/alerting/rules watch (docs/metrics-labels.md).
var (
	// retainedWAL is the WAL each source's slot holds back in the
	// customer's database: a source that stops reading makes it grow until
	// the database's disk is full.
	retainedWAL = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "changeport_source_retained_wal_bytes",
		Help: "The WAL a Postgres CDC source's replication slot keeps in the customer's database, in bytes.",
	}, []string{"tenant", "source"})
	safeWAL = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "changeport_source_slot_safe_wal_bytes",
		Help: "How much more WAL a source's slot may keep before the database invalidates it, in bytes; absent without max_slot_wal_keep_size.",
	}, []string{"tenant", "source"})
	slotLost = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "changeport_source_slot_lost",
		Help: "1 once the database has invalidated a source's slot (wal_status lost), else 0.",
	}, []string{"tenant", "source"})
	slotChecked = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "changeport_source_slot_checked_timestamp_seconds",
		Help: "When the source controller last read a source's slot in its database, in seconds since the epoch.",
	}, []string{"tenant", "source"})
	// sourceBehind says nothing for the time the source controller cannot
	// read the slot, which slotChecked tells.
	sourceBehind = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "changeport_source_behind_seconds",
		Help: "How long ago, when its slot was last read, the source had last read everything in its database, in seconds; 0 while it confirms what the database held 20 seconds before.",
	}, []string{"tenant", "source"})
	sourcePhase = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "changeport_source_phase",
		Help: "1 for a source's phase, 0 for the other phases.",
	}, []string{"tenant", "source", "phase"})
	// schemaChangesUnacknowledged counts the schema changes a topic of the
	// sources keeps that can hurt its consumers and no admin acknowledged,
	// by severity: Caution, Breaking or Dangerous. A Postgres source's topic
	// is told by its source and table, and a custom one's by the topic
	// alone, which several sources may write.
	schemaChangesUnacknowledged = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "changeport_source_schema_changes_unacknowledged",
		Help: "The schema changes a Postgres source's table, or a topic custom sources write, keeps that can hurt consumers and are not acknowledged, by severity.",
	}, []string{"tenant", "kind", "source", "table", "topic", "severity"})
)

// phases are the phases changeport_source_phase reports.
var phases = []string{
	v1alpha1.PhasePending, v1alpha1.PhaseSnapshotting, v1alpha1.PhaseStreaming,
	v1alpha1.PhaseStopped, v1alpha1.PhaseFailed, v1alpha1.PhaseDeleting,
}

func init() {
	metrics.Registry.MustRegister(retainedWAL, safeWAL, slotLost, slotChecked, sourceBehind, sourcePhase, schemaChangesUnacknowledged)
}

func tenantOf(source *v1alpha1.PostgresSource) string {
	return strings.TrimPrefix(source.Namespace, provisioning.NamespacePrefix)
}

// recordSlot records a reading of a source's slot, taken at at, and since
// when the source is behind, zero if it is not.
func recordSlot(source *v1alpha1.PostgresSource, state cdc.SlotState, behindSince, at time.Time) {
	tenant := tenantOf(source)
	slotChecked.WithLabelValues(tenant, source.Name).Set(float64(at.Unix()))
	if !state.Exists {
		retainedWAL.DeleteLabelValues(tenant, source.Name)
		safeWAL.DeleteLabelValues(tenant, source.Name)
		slotLost.DeleteLabelValues(tenant, source.Name)
		sourceBehind.DeleteLabelValues(tenant, source.Name)
		return
	}
	behind := 0.0
	if !behindSince.IsZero() {
		behind = at.Sub(behindSince).Seconds()
	}
	sourceBehind.WithLabelValues(tenant, source.Name).Set(behind)
	retainedWAL.WithLabelValues(tenant, source.Name).Set(float64(state.RetainedBytes))
	if state.SafeWALSize != nil {
		safeWAL.WithLabelValues(tenant, source.Name).Set(float64(*state.SafeWALSize))
	} else {
		safeWAL.DeleteLabelValues(tenant, source.Name)
	}
	lost := 0.0
	if state.WALStatus == walStatusLost {
		lost = 1
	}
	slotLost.WithLabelValues(tenant, source.Name).Set(lost)
}

// recordLastReading records a slot's last reading as its source's status has
// it, if any.
func recordLastReading(source *v1alpha1.PostgresSource, slot *v1alpha1.SlotStatus) {
	if slot == nil {
		return
	}
	var behindSince time.Time
	if slot.BehindSince != nil {
		behindSince = slot.BehindSince.Time
	}
	recordSlot(source, cdc.SlotState{
		Exists: true, Active: slot.Active, RetainedBytes: slot.RetainedWALBytes, WALStatus: slot.WALStatus, SafeWALSize: slot.SafeWALSizeBytes,
	}, behindSince, slot.CheckedAt.Time)
}

// recordPhase records a source's phase.
func recordPhase(source *v1alpha1.PostgresSource, phase string) {
	tenant := tenantOf(source)
	for _, p := range phases {
		value := 0.0
		if p == phase {
			value = 1
		}
		sourcePhase.WithLabelValues(tenant, source.Name, p).Set(value)
	}
}

// recordSchemaChanges counts the schema changes a Postgres source's tables
// keep and no admin acknowledged, for each table of its spec and severity
// that has any. A table removed from the spec stays in the status until the
// source streams again, without counting.
func recordSchemaChanges(source *v1alpha1.PostgresSource, tables []v1alpha1.TableStatus) {
	counts := map[schemaSeries]float64{}
	for _, table := range tables {
		if !slices.ContainsFunc(source.Spec.Tables, func(t v1alpha1.PostgresTable) bool { return t.Schema == table.Schema && t.Name == table.Name }) {
			continue
		}
		name := cdc.Table{Schema: table.Schema, Name: table.Name}.String()
		countUnacknowledged(counts, schemaSeries{kind: v1alpha1.SourceKindPostgres, source: source.Name, table: name}, table.SchemaChanges)
	}
	setSchemaChanges(tenantOf(source), counts, func(s schemaSeries) bool {
		return s.kind == v1alpha1.SourceKindPostgres && s.source == source.Name
	})
}

// recordTopicSchemaChanges counts the schema changes a topic custom sources
// write keeps and no admin acknowledged, for each severity that has any.
func recordTopicSchemaChanges(schemas *v1alpha1.TopicSchemas, changes []v1alpha1.SchemaChange) {
	counts := map[schemaSeries]float64{}
	countUnacknowledged(counts, schemaSeries{kind: v1alpha1.SourceKindCustom, topic: schemas.Spec.Topic}, changes)
	setSchemaChanges(schemaregistry.CustomerID(schemas.Namespace), counts, func(s schemaSeries) bool {
		return s.kind == v1alpha1.SourceKindCustom && s.topic == schemas.Spec.Topic
	})
}

// forgetTopicSchemaChanges removes the series of every topic custom sources
// write in a namespace but the ones named.
func forgetTopicSchemaChanges(namespace string, but []string) {
	setSchemaChanges(schemaregistry.CustomerID(namespace), nil, func(s schemaSeries) bool {
		return s.kind == v1alpha1.SourceKindCustom && !slices.Contains(but, s.topic)
	})
}

// schemaSeries is a tenant's series of schemaChangesUnacknowledged.
type schemaSeries struct{ kind, source, table, topic, severity string }

// countUnacknowledged adds the unacknowledged changes to the counts of
// topic's series.
func countUnacknowledged(counts map[schemaSeries]float64, topic schemaSeries, changes []v1alpha1.SchemaChange) {
	for _, change := range changes {
		if change.AcknowledgedBy == "" {
			topic.severity = change.Severity
			counts[topic]++
		}
	}
}

// setSchemaChanges sets a tenant's counts, and deletes the series among
// those of the counts' that have none anymore. Each count is set once and
// only gone series are deleted, so a scrape never sees a count missing or
// part done.
func setSchemaChanges(tenant string, counts map[schemaSeries]float64, among func(schemaSeries) bool) {
	for s, n := range counts {
		schemaChangesUnacknowledged.WithLabelValues(tenant, s.kind, s.source, s.table, s.topic, s.severity).Set(n)
	}
	metrics := make(chan prometheus.Metric)
	go func() {
		schemaChangesUnacknowledged.Collect(metrics)
		close(metrics)
	}()
	var gone []prometheus.Labels
	for metric := range metrics {
		var m dto.Metric
		if err := metric.Write(&m); err != nil {
			continue
		}
		labels := prometheus.Labels{}
		for _, pair := range m.GetLabel() {
			labels[pair.GetName()] = pair.GetValue()
		}
		s := schemaSeries{kind: labels["kind"], source: labels["source"], table: labels["table"], topic: labels["topic"], severity: labels["severity"]}
		if _, counted := counts[s]; labels["tenant"] == tenant && among(s) && !counted {
			gone = append(gone, labels)
		}
	}
	for _, labels := range gone {
		schemaChangesUnacknowledged.Delete(labels)
	}
}

// forgetSourceMetrics removes a deleted source's series.
func forgetSourceMetrics(source *v1alpha1.PostgresSource) {
	tenant := tenantOf(source)
	for _, gauge := range []*prometheus.GaugeVec{retainedWAL, safeWAL, slotLost, slotChecked, sourceBehind} {
		gauge.DeleteLabelValues(tenant, source.Name)
	}
	sourcePhase.DeletePartialMatch(prometheus.Labels{"tenant": tenant, "source": source.Name})
	recordSchemaChanges(source, nil)
}
