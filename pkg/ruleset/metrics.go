package ruleset

import (
	"github.com/prometheus/client_golang/prometheus"
)

// evaluationErrors counts the failed evaluations of each rule set, from 0 at Compile, so that the first error shows.
// NVSentinel: commons/pkg/ruleset/metrics.go: NewMetrics
var evaluationErrors = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "accelerator_health_rule_set_errors_total",
		Help: "The evaluations of a rule set that failed, such as a rule that reads a field that the entry does not " +
			"have, by rule set.",
	},
	[]string{"rule_set"},
)

// Metrics returns the metrics of the package, for the registry of the binary.
func Metrics() []prometheus.Collector {
	return []prometheus.Collector{evaluationErrors}
}
