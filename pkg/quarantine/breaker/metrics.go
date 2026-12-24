package breaker

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// The labels of a breaker: the PipelinePolicy and the name of the breaker in the policy.
const (
	// labelPolicy is the label of the PipelinePolicy of a breaker.
	labelPolicy = "policy"
	// labelBreaker is the label of the name of a breaker in its policy.
	labelBreaker = "breaker"
)

var (
	// breakerState is 1 for the state of each breaker, and 0 for its other state.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: FaultQuarantineBreakerState
	breakerState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_quarantine_breaker_state",
			Help: "1 for the state of a circuit breaker of the quarantine stage, and 0 for its other state, by policy, " +
				"breaker and state: CLOSED or TRIPPED.",
		},
		[]string{labelPolicy, labelBreaker, "state"},
	)

	// breakerUtilization is the share of the threshold that the cordons of the window use, at the last check.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: FaultQuarantineBreakerUtilization
	breakerUtilization = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_quarantine_breaker_utilization",
			Help: "The cordons of the window of a circuit breaker divided by its threshold, at the last check.",
		},
		[]string{labelPolicy, labelBreaker},
	)

	// breakerThreshold is the threshold of a breaker in nodes, at the last check.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: FaultQuarantineBreakerThresholdNodes
	breakerThreshold = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_quarantine_breaker_threshold_nodes",
			Help: "The threshold of a circuit breaker in nodes, at the last check.",
		},
		[]string{labelPolicy, labelBreaker},
	)

	// breakerCheckDuration is the duration of a check of a breaker that is not TRIPPED.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: FaultQuarantineGetTotalNodesDuration
	breakerCheckDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "accelerator_health_quarantine_breaker_check_duration_seconds",
			Help: "The duration of a check of a circuit breaker that is not TRIPPED: the count of the nodes and of " +
				"the quarantines.",
			Buckets: []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
		},
		[]string{labelPolicy, labelBreaker},
	)
)

// Metrics returns the metrics of the package, for the registry of the binary.
func Metrics() []prometheus.Collector {
	return []prometheus.Collector{breakerState, breakerUtilization, breakerThreshold, breakerCheckDuration}
}

// recordState sets the state gauge of the breaker: 1 for state, and 0 for the other state.
func (b *SlidingWindowBreaker) recordState(state State) {
	other := StateTripped
	if state == StateTripped {
		other = StateClosed
	}

	breakerState.WithLabelValues(b.cfg.Policy, b.cfg.Breaker, string(state)).Set(1)
	breakerState.WithLabelValues(b.cfg.Policy, b.cfg.Breaker, string(other)).Set(0)
}

// recordCheck sets the utilization and the threshold gauges of a check, and observes its duration from start.
func (b *SlidingWindowBreaker) recordCheck(recentCordonedNodes, threshold int, start time.Time) {
	labels := prometheus.Labels{labelPolicy: b.cfg.Policy, labelBreaker: b.cfg.Breaker}

	breakerCheckDuration.With(labels).Observe(time.Since(start).Seconds())

	if threshold > 0 {
		breakerUtilization.With(labels).Set(float64(recentCordonedNodes) / float64(threshold))
	}

	breakerThreshold.With(labels).Set(float64(threshold))
}
