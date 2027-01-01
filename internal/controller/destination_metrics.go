package controller

import (
	"slices"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/delivery"
	"github.com/ReneP92/changeport/internal/provisioning"
)

// destinationLands is 1 for each Snowflake destination the sink should be
// landing, by tenant and destination, which the operators' alerts compare
// with the sink's own series (deploy/base/alerting/rules, docs/metrics-labels.md).
var destinationLands = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "changeport_destination_lands",
	Help: "1 while the Snowflake sink should run a destination's engine: it runs, has passed its checks, and is neither refused nor waiting for its source; else 0.",
}, []string{"tenant", "destination"})

// destinationCreated is when each Snowflake destination was made, by tenant
// and destination: what the sink reported before is of an earlier
// destination of its name, which the alerts leave out.
var destinationCreated = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "changeport_destination_created_timestamp_seconds",
	Help: "When the Snowflake destination was made.",
}, []string{"tenant", "destination"})

func init() {
	metrics.Registry.MustRegister(destinationLands, destinationCreated, streaming, differing)
}

// streamingDestinations exports the streaming destinations that land, and
// their tables that should follow their source within moments, which the
// alert on them watches: the sink's own series go when it does. A
// destination's series change at once, so that no scrape finds it without
// one it keeps, which would clear its alert.
type streamingDestinations struct {
	mu            sync.Mutex
	byDestination map[destinationKey]streamingDestination
}

type destinationKey struct{ tenant, name string }

type streamingDestination struct {
	// source is the Postgres source, empty for a custom one.
	source string
	tables []streamingTable
}

type streamingTable struct{ name, topic string }

var (
	streaming = &streamingDestinations{byDestination: map[destinationKey]streamingDestination{}}

	destinationStreaming = prometheus.NewDesc("changeport_destination_streaming",
		"1 for each Snowflake destination that streams and that the sink should land, with its Postgres source.",
		[]string{"tenant", "destination", "source"}, nil)
	destinationTableStreaming = prometheus.NewDesc("changeport_destination_table_streaming",
		"1 for each table of a streaming destination that should follow its source: not one that is refused, stopped, being copied for the first time or resynced.",
		[]string{"tenant", "destination", "table", "topic"}, nil)
)

// Describe implements prometheus.Collector.
func (s *streamingDestinations) Describe(descs chan<- *prometheus.Desc) {
	descs <- destinationStreaming
	descs <- destinationTableStreaming
}

// Collect implements prometheus.Collector.
func (s *streamingDestinations) Collect(collected chan<- prometheus.Metric) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, d := range s.byDestination {
		collected <- prometheus.MustNewConstMetric(destinationStreaming, prometheus.GaugeValue, 1, key.tenant, key.name, d.source)
		for _, table := range d.tables {
			collected <- prometheus.MustNewConstMetric(destinationTableStreaming, prometheus.GaugeValue, 1, key.tenant, key.name, table.name, table.topic)
		}
	}
}

func (s *streamingDestinations) set(key destinationKey, d streamingDestination) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byDestination[key] = d
}

func (s *streamingDestinations) forget(key destinationKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.byDestination, key)
}

// recordStreaming records which of a destination's tables should follow
// their source, by their status. source is nil for a custom source.
func recordStreaming(destination *v1alpha1.SnowflakeDestination, tables []v1alpha1.DestinationTableStatus, source *v1alpha1.PostgresSource) {
	if !destination.Lands() || !destination.Streaming() {
		return
	}
	d := streamingDestination{source: destination.Spec.Source}
	for _, status := range tables {
		table := cdc.Table{Schema: status.Schema, Name: status.Name}
		resyncing := status.Resync != nil && status.Resync.State == v1alpha1.ResyncCopying
		if status.State == v1alpha1.TableRefused || status.State == v1alpha1.TableStopped || resyncing || delivery.Loading(status, source, table) {
			continue
		}
		d.tables = append(d.tables, streamingTable{name: table.String(), topic: cdc.SourceTopic(destination.SourceName(), table)})
	}
	streaming.set(destinationKeyOf(destination.Namespace, destination.Name), d)
}

// differingDestinations exports by how many rows the tables of the
// destinations differ from their source, by the last result of their row
// checks (docs/snowflake.md, Row counts): the sink's own series would go
// while it is down or a destination is paused, though the rows still
// differ. A destination's series change at once, as those of
// streamingDestinations do.
type differingDestinations struct {
	mu            sync.Mutex
	byDestination map[destinationKey]map[string]int64
}

var (
	differing = &differingDestinations{byDestination: map[destinationKey]map[string]int64{}}

	destinationRowDifference = prometheus.NewDesc("changeport_destination_row_difference",
		"By how many rows a table of a Snowflake destination differs from its Postgres source, missing or too many, while its last row check found a difference twice.",
		[]string{"tenant", "destination", "table"}, nil)
)

// Describe implements prometheus.Collector.
func (d *differingDestinations) Describe(descs chan<- *prometheus.Desc) {
	descs <- destinationRowDifference
}

// Collect implements prometheus.Collector.
func (d *differingDestinations) Collect(collected chan<- prometheus.Metric) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for key, tables := range d.byDestination {
		for table, rows := range tables {
			collected <- prometheus.MustNewConstMetric(destinationRowDifference, prometheus.GaugeValue, float64(rows), key.tenant, key.name, table)
		}
	}
}

func (d *differingDestinations) set(key destinationKey, tables map[string]int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.byDestination[key] = tables
}

func (d *differingDestinations) forget(key destinationKey) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.byDestination, key)
}

// rowDifferencesOf are the tables a destination still delivers whose last
// result is a difference, each with by how many rows.
func rowDifferencesOf(destination *v1alpha1.SnowflakeDestination) map[string]int64 {
	delivered := destination.SourceTables()
	tables := map[string]int64{}
	for _, status := range destination.Status.Tables {
		check := status.RowCheck
		if check == nil || check.Result != v1alpha1.RowCheckDiffers || !slices.Contains(delivered, v1alpha1.PostgresTable{Schema: status.Schema, Name: status.Name}) {
			continue
		}
		rows := check.Difference()
		tables[cdc.Table{Schema: status.Schema, Name: status.Name}.String()] = max(rows, -rows)
	}
	return tables
}

func destinationKeyOf(namespace, name string) destinationKey {
	return destinationKey{tenant: strings.TrimPrefix(namespace, provisioning.NamespacePrefix), name: name}
}

// recordDestination records whether the sink should land a destination, when
// it was made, which of its tables' rows differ, and that it does not
// stream, if so.
func recordDestination(destination *v1alpha1.SnowflakeDestination) {
	lands := 0.0
	if destination.Lands() {
		lands = 1
	}
	key := destinationKeyOf(destination.Namespace, destination.Name)
	if !destination.Lands() || !destination.Streaming() {
		streaming.forget(key)
	}
	differing.set(key, rowDifferencesOf(destination))
	destinationLands.WithLabelValues(key.tenant, key.name).Set(lands)
	destinationCreated.WithLabelValues(key.tenant, key.name).Set(float64(destination.CreationTimestamp.Unix()))
}

// forgetDestinationMetrics removes a deleted destination's series.
func forgetDestinationMetrics(namespace, name string) {
	key := destinationKeyOf(namespace, name)
	destinationLands.DeleteLabelValues(key.tenant, key.name)
	destinationCreated.DeleteLabelValues(key.tenant, key.name)
	differing.forget(key)
	streaming.forget(key)
}
