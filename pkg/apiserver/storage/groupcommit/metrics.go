package groupcommit

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// The namespace, the subsystem and the label of the metrics of the groups.
const (
	// metricsNamespace is the namespace of the metrics.
	metricsNamespace = "accelerator_health"

	// subsystemStorage is the subsystem of the metrics of the storage.
	subsystemStorage = "storage"

	// labelResource is the label of the resource.
	labelResource = "resource"
)

var (
	// queueWait is the wait of each write in the queue of its resource, from its call to the start of its group.
	queueWait = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemStorage,
			Name:           "group_queue_wait_seconds",
			Help:           "The wait of a write in the queue of its resource, from its call to the start of its group.",
			Buckets:        []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// groupWrites is the number of the writes of each group: the size of the group.
	groupWrites = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemStorage,
			Name:           "group_writes",
			Help:           "The number of the writes of each group of a resource, which commit in one transaction.",
			Buckets:        metrics.ExponentialBuckets(1, 2, 9),
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// groups counts the groups of each resource.
	groups = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemStorage,
			Name:           "groups_total",
			Help:           "The groups of writes of a resource that the apiserver wrote, or tried to write.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// failedGroups counts the groups of each resource that failed.
	failedGroups = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemStorage,
			Name:           "group_failures_total",
			Help:           "The groups of writes of a resource that failed: each write of the group got the error.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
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
