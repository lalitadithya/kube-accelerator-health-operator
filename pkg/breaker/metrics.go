package breaker

import (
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

	// breakerNodes is the number of the nodes of the pool of a breaker, which scales its percentages, at the last check.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: FaultQuarantineBreakerNodes
	breakerNodes = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_quarantine_breaker_nodes",
			Help: "The number of the nodes of the pool of a circuit breaker, which scales its percentages, at the last " +
				"check: the nodes that its match selects, or all the nodes.",
		},
		[]string{labelPolicy, labelBreaker},
	)

	// breakerUtilization is the number of the new quarantines of the window of a breaker divided by the nodes of its pool.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: FaultQuarantineBreakerUtilization
	breakerUtilization = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_quarantine_breaker_utilization",
			Help: "The new quarantines of the window of a circuit breaker divided by the number of the nodes of its pool, " +
				"after the last check of a breaker with maxQuarantinedInWindow.",
		},
		[]string{labelPolicy, labelBreaker},
	)

	// breakerThreshold is the window limit of a breaker in nodes, and the bound that gives it, at the last check.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: FaultQuarantineBreakerThresholdNodes
	breakerThreshold = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_quarantine_breaker_threshold_nodes",
			Help: "The most new quarantines in the window of a circuit breaker, in nodes, by bound: " +
				"maxQuarantinedInWindow, or fleetSize when the bound is more than the number of the nodes of its pool.",
		},
		[]string{labelPolicy, labelBreaker, "bound"},
	)

	// breakerQuarantined is the number of the quarantines that hold in the pool of a breaker, at the last check.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: FaultQuarantineBreakerCordonedNodes
	breakerQuarantined = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_quarantine_breaker_quarantined_nodes",
			Help: "The quarantines of the policy that hold on the nodes of the pool of a circuit breaker, with the node " +
				"of the check, at the last check of a breaker with maxQuarantined.",
		},
		[]string{labelPolicy, labelBreaker},
	)

	// breakerQuarantinedThreshold is the limit maxQuarantined of a breaker in nodes, at the last check.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: FaultQuarantineBreakerCordonedThresholdNodes
	breakerQuarantinedThreshold = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_quarantine_breaker_quarantined_threshold_nodes",
			Help: "The most quarantines of the policy of a circuit breaker that hold, in nodes: maxQuarantined, at the " +
				"last check.",
		},
		[]string{labelPolicy, labelBreaker},
	)

	// breakerCheckDuration is the duration of a check of a breaker that is not TRIPPED.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: FaultQuarantineGetTotalNodesDuration
	breakerCheckDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "accelerator_health_quarantine_breaker_check_duration_seconds",
			Help:    "The duration of a check of the bounds of a circuit breaker that is not TRIPPED.",
			Buckets: []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
		},
		[]string{labelPolicy, labelBreaker},
	)
)

// Metrics returns the metrics of the package, for the registry of the binary.
func Metrics() []prometheus.Collector {
	return []prometheus.Collector{
		breakerState,
		breakerNodes,
		breakerUtilization,
		breakerThreshold,
		breakerQuarantined,
		breakerQuarantinedThreshold,
		breakerCheckDuration,
	}
}

// recordState sets the state gauge of the breaker: 1 for its state, and 0 for the other state.
func (b *slidingWindowBreaker) recordState() {
	other := StateTripped
	if b.state == StateTripped {
		other = StateClosed
	}

	breakerState.WithLabelValues(b.policy, b.circuitBreaker.Name, string(b.state)).Set(1)
	breakerState.WithLabelValues(b.policy, b.circuitBreaker.Name, string(other)).Set(0)
}

// labels returns the labels of the metrics of the breaker.
func (b *slidingWindowBreaker) labels() prometheus.Labels {
	return prometheus.Labels{labelPolicy: b.policy, labelBreaker: b.circuitBreaker.Name}
}

// recordWindow sets the gauges of the number of the nodes, and of the window: its utilization and its limit.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.IsTripped
func (b *slidingWindowBreaker) recordWindow(totalNodes, recentCordonedNodes, threshold int, bound string) {
	breakerNodes.With(b.labels()).Set(float64(totalNodes))

	if !b.windowed() {
		return
	}

	breakerUtilization.With(b.labels()).Set(float64(recentCordonedNodes) / float64(totalNodes))
	breakerThreshold.DeletePartialMatch(b.labels())
	breakerThreshold.WithLabelValues(b.policy, b.circuitBreaker.Name, bound).Set(float64(threshold))
}

// recordUtilization sets the utilization of a breaker with a window: the cordons of the window divided by the pool.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.IsTripped
func (b *slidingWindowBreaker) recordUtilization() {
	nodes := b.pool.nodes.Load()

	if !b.windowed() || nodes == 0 {
		return
	}

	breakerUtilization.With(b.labels()).Set(float64(b.sumBuckets()) / float64(nodes))
}

// recordStanding sets the gauges of the quarantines that hold and of their limit, for a breaker with maxQuarantined.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.standingBoundReached
func (b *slidingWindowBreaker) recordStanding(cordonedNodes, standingThreshold int) {
	if b.circuitBreaker.MaxQuarantined == nil {
		return
	}

	breakerQuarantined.With(b.labels()).Set(float64(cordonedNodes))
	breakerQuarantinedThreshold.With(b.labels()).Set(float64(standingThreshold))
}
