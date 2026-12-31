package ruleset

import (
	"github.com/prometheus/client_golang/prometheus"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

var (
	// matches counts the decisions that each rule set won, by stage and rule set.
	// NVSentinel: commons/pkg/ruleset/metrics.go: NewMetrics
	matches = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_rule_set_matches_total",
			Help: "The decisions that a rule set won, by stage and rule set.",
		},
		[]string{sharedtypes.MetricsLabelStage, labelRuleSet},
	)

	// evaluationErrors counts the failed evaluations of each rule set, by stage and rule set.
	// NVSentinel: commons/pkg/ruleset/metrics.go: NewMetrics
	evaluationErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_rule_set_errors_total",
			Help: "The evaluations of a rule set that failed, such as a rule that reads a field that the entry does not " +
				"have, by stage and rule set.",
		},
		[]string{sharedtypes.MetricsLabelStage, labelRuleSet},
	)
)

// Metrics returns the metrics of the package, for the registry of the binary.
func Metrics() []prometheus.Collector {
	return []prometheus.Collector{matches, evaluationErrors}
}
