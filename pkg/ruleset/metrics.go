package ruleset

import (
	"github.com/prometheus/client_golang/prometheus"
)

// The labels of the metrics of the rule sets.
const (
	// labelStage is the label of the stage that evaluates the rule sets, such as quarantine.
	labelStage = "stage"
	// labelRuleSet is the label of the rule set.
	labelRuleSet = "rule_set"
)

var (
	// matches counts the decisions that each rule set won, by stage and rule set.
	// NVSentinel: commons/pkg/ruleset/metrics.go: NewMetrics
	matches = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_rule_set_matches_total",
			Help: "The decisions that a rule set won, by stage and rule set.",
		},
		[]string{labelStage, labelRuleSet},
	)

	// evaluationErrors counts the failed evaluations of each rule set, by stage and rule set.
	// NVSentinel: commons/pkg/ruleset/metrics.go: NewMetrics
	evaluationErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_rule_set_errors_total",
			Help: "The evaluations of a rule set that failed, such as a rule that reads a field that the entry does not " +
				"have, by stage and rule set.",
		},
		[]string{labelStage, labelRuleSet},
	)
)

// Metrics returns the metrics of the package, for the registry of the binary.
func Metrics() []prometheus.Collector {
	return []prometheus.Collector{matches, evaluationErrors}
}
