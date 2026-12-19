package breaker

// This file is the metrics of the circuit breakers, on /metrics of the quarantine pods. The scale report of NVSentinel
// read the state, the utilization and the threshold of a breaker at its trip. It also found that the check of the
// breaker costs a part of the rate of the cordons.
//
// The apiserver also uses this package, for the names of the ConfigMaps of the breakers. Each binary serves another
// registry on /metrics, so the package registers nothing: the controller-manager adds Metrics to its registry.

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// The labels of a breaker: the PipelinePolicy and the name of the breaker in the policy.
const (
	labelPolicy  = "policy"
	labelBreaker = "breaker"
)

var (
	// breakerState is 1 for the state of each breaker, and 0 for its other state.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: breakerState
	breakerState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "accelerator_health_quarantine_breaker_state",
		Help: "1 for the state of a circuit breaker of the quarantine stage, and 0 for its other state, by policy, " +
			"breaker and state: CLOSED or TRIPPED.",
	}, []string{labelPolicy, labelBreaker, "state"})

	// breakerUtilization is the share of the threshold that the cordons of the window use, at the last check.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: breakerUtilization
	breakerUtilization = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "accelerator_health_quarantine_breaker_utilization",
		Help: "The cordons of the window of a circuit breaker divided by its threshold, at the last check.",
	}, []string{labelPolicy, labelBreaker})

	// breakerThreshold is the threshold of a breaker in nodes, with the bound that gives it, at the last check.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: breakerThresholdNodes
	breakerThreshold = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "accelerator_health_quarantine_breaker_threshold_nodes",
		Help: "The threshold of a circuit breaker in nodes, with the bound that gives it, at the last check.",
	}, []string{labelPolicy, labelBreaker, "bound"})

	// breakerCheckDuration is the duration of a check of a breaker that is not TRIPPED: the count of the nodes and of
	// the quarantines.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: getTotalNodesDuration
	breakerCheckDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "accelerator_health_quarantine_breaker_check_duration_seconds",
		Help: "The duration of a check of a circuit breaker that is not TRIPPED: the count of the nodes and of " +
			"the quarantines.",
		Buckets: []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
	}, []string{labelPolicy, labelBreaker})
)

// Metrics returns the metrics of the package, for the registry of the binary.
func Metrics() []prometheus.Collector {
	return []prometheus.Collector{breakerState, breakerUtilization, breakerThreshold, breakerCheckDuration}
}

// recordState sets the state gauge of the breaker.
func (b *SlidingWindowBreaker) recordState(s State) {
	for _, state := range []State{StateClosed, StateTripped} {
		value := 0.0
		if state == s {
			value = 1
		}

		breakerState.WithLabelValues(b.cfg.Policy, b.cfg.Breaker, string(state)).Set(value)
	}
}

// recordCheck sets the gauges of a check of the breaker: the utilization of its threshold, and the threshold with
// its bound. It also observes the duration of the check from start.
func (b *SlidingWindowBreaker) recordCheck(recentCordonedNodes, threshold int, bound Bound, start time.Time) {
	labels := prometheus.Labels{labelPolicy: b.cfg.Policy, labelBreaker: b.cfg.Breaker}

	breakerCheckDuration.With(labels).Observe(time.Since(start).Seconds())

	if threshold > 0 {
		breakerUtilization.With(labels).Set(float64(recentCordonedNodes) / float64(threshold))
	}

	breakerThreshold.DeletePartialMatch(labels)
	breakerThreshold.WithLabelValues(b.cfg.Policy, b.cfg.Breaker, string(bound)).Set(float64(threshold))
}
