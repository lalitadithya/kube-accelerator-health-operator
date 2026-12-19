package ruleset

// This file is the metric of the rule sets that fail to evaluate. The apiserver and the controller-manager both use
// this package, and each binary serves another registry on /metrics. So the package registers nothing: each binary adds
// Metrics to its own registry. The stages count the rule sets that win in their records (see package stage).

import (
	"github.com/prometheus/client_golang/prometheus"
)

// evaluationErrors counts the evaluations of a rule set that failed, by rule set. Compile sets the count of each rule
// set to 0, so that the first error shows as an increase.
// NVSentinel: commons/pkg/ruleset/metrics.go: ruleSetErrors
var evaluationErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "accelerator_health_rule_set_errors_total",
	Help: "The evaluations of a rule set that failed, such as a rule that reads a field that the failure does not " +
		"have, by rule set.",
}, []string{"rule_set"})

// Metrics returns the metrics of the package, for the registry of the binary.
func Metrics() []prometheus.Collector {
	return []prometheus.Collector{evaluationErrors}
}
