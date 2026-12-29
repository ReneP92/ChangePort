package controller

import (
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
	metrics.Registry.MustRegister(destinationLands, destinationCreated, streaming)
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

func destinationKeyOf(namespace, name string) destinationKey {
	return destinationKey{tenant: strings.TrimPrefix(namespace, provisioning.NamespacePrefix), name: name}
}

// recordDestination records whether the sink should land a destination, when
// it was made, and that it does not stream, if so.
func recordDestination(destination *v1alpha1.SnowflakeDestination) {
	lands := 0.0
	if destination.Lands() {
		lands = 1
	}
	key := destinationKeyOf(destination.Namespace, destination.Name)
	if !destination.Lands() || !destination.Streaming() {
		streaming.forget(key)
	}
	destinationLands.WithLabelValues(key.tenant, key.name).Set(lands)
	destinationCreated.WithLabelValues(key.tenant, key.name).Set(float64(destination.CreationTimestamp.Unix()))
}

// forgetDestinationMetrics removes a deleted destination's series.
func forgetDestinationMetrics(namespace, name string) {
	key := destinationKeyOf(namespace, name)
	destinationLands.DeleteLabelValues(key.tenant, key.name)
	destinationCreated.DeleteLabelValues(key.tenant, key.name)
	streaming.forget(key)
}
