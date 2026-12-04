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

func init() {
	metrics.Registry.MustRegister(destinationLands)
}

// recordDestination records whether the sink should land a destination.
func recordDestination(destination *v1alpha1.SnowflakeDestination) {
	lands := 0.0
	if destination.Lands() {
		lands = 1
	}
	destinationLands.WithLabelValues(strings.TrimPrefix(destination.Namespace, provisioning.NamespacePrefix), destination.Name).Set(lands)
}

// forgetDestinationMetrics removes a deleted destination's series.
func forgetDestinationMetrics(namespace, name string) {
	destinationLands.DeleteLabelValues(strings.TrimPrefix(namespace, provisioning.NamespacePrefix), name)
}
