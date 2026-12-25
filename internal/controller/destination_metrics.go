package controller

import (
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/ReneP92/changeport/api/v1alpha1"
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
	metrics.Registry.MustRegister(destinationLands, destinationCreated)
}

// recordDestination records whether the sink should land a destination, and
// when it was made.
func recordDestination(destination *v1alpha1.SnowflakeDestination) {
	lands := 0.0
	if destination.Lands() {
		lands = 1
	}
	tenant := strings.TrimPrefix(destination.Namespace, provisioning.NamespacePrefix)
	destinationLands.WithLabelValues(tenant, destination.Name).Set(lands)
	destinationCreated.WithLabelValues(tenant, destination.Name).Set(float64(destination.CreationTimestamp.Unix()))
}

// forgetDestinationMetrics removes a deleted destination's series.
func forgetDestinationMetrics(namespace, name string) {
	tenant := strings.TrimPrefix(namespace, provisioning.NamespacePrefix)
	destinationLands.DeleteLabelValues(tenant, name)
	destinationCreated.DeleteLabelValues(tenant, name)
}
