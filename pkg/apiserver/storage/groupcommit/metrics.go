package groupcommit

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

var (
	// queueWait is the wait of each write in the queue of its resource, from its call to the start of its group.
	queueWait = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      sharedtypes.MetricsNamespace,
			Subsystem:      sharedtypes.MetricsSubsystemStorage,
			Name:           "group_queue_wait_seconds",
			Help:           "The wait of a write in the queue of its resource, from its call to the start of its group.",
			Buckets:        []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
			StabilityLevel: metrics.ALPHA,
		},
		[]string{sharedtypes.MetricsLabelResource},
	)

	// groupWrites is the number of the writes of each group: the size of the group.
	groupWrites = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      sharedtypes.MetricsNamespace,
			Subsystem:      sharedtypes.MetricsSubsystemStorage,
			Name:           "group_writes",
			Help:           "The number of the writes of each group of a resource, which commit in one transaction.",
			Buckets:        metrics.ExponentialBuckets(1, 2, 9),
			StabilityLevel: metrics.ALPHA,
		},
		[]string{sharedtypes.MetricsLabelResource},
	)

	// groups counts the groups of each resource.
	groups = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      sharedtypes.MetricsNamespace,
			Subsystem:      sharedtypes.MetricsSubsystemStorage,
			Name:           "groups_total",
			Help:           "The groups of writes of a resource that the apiserver wrote, or tried to write.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{sharedtypes.MetricsLabelResource},
	)

	// failedGroups counts the groups of each resource that failed.
	failedGroups = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      sharedtypes.MetricsNamespace,
			Subsystem:      sharedtypes.MetricsSubsystemStorage,
			Name:           "group_failures_total",
			Help:           "The groups of writes of a resource that failed: each write of the group got the error.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{sharedtypes.MetricsLabelResource},
	)

	// registerMetricsOnce adds the metrics to the registry once.
	registerMetricsOnce sync.Once
)

// RegisterMetrics adds the metrics of the groups to the registry of /metrics. A second call does nothing.
func RegisterMetrics() {
	registerMetricsOnce.Do(func() {
		legacyregistry.MustRegister(queueWait, groupWrites, groups, failedGroups)
	})
}
