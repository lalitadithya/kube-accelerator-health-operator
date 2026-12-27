package grouplock

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// The namespace, the subsystem and the label of the metrics of the locks.
const (
	// metricsNamespace is the namespace of the metrics.
	metricsNamespace = "accelerator_health"

	// subsystemStorage is the subsystem of the metrics of the storage.
	subsystemStorage = "storage"

	// labelResource is the label of the resource.
	labelResource = "resource"
)

// latencyBuckets are the buckets of the waits and the holds, in seconds, from 0.1 ms to 30 s.
var latencyBuckets = []float64{
	0.0001,
	0.00025,
	0.0005,
	0.001,
	0.0025,
	0.005,
	0.01,
	0.025,
	0.05,
	0.1,
	0.25,
	0.5,
	1,
	2.5,
	5,
	10,
	30,
}

var (
	// lockWait is the wait of each group for the lock of its resource.
	lockWait = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemStorage,
			Name:           "lock_wait_seconds",
			Help:           "The wait of a group of writes of a resource for the lock of the resource in Valkey.",
			Buckets:        latencyBuckets,
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// lockHold is the time of each hold of the lock of a resource, from the take to the release.
	lockHold = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemStorage,
			Name:           "lock_hold_seconds",
			Help:           "The time from the take to the release of the lock of a resource by a group of writes.",
			Buckets:        latencyBuckets,
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// lockFallbacks counts the groups that committed with no lock, because Valkey did not answer.
	lockFallbacks = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemStorage,
			Name:           "lock_fallbacks_total",
			Help:           "The groups of writes of a resource that committed with no lock, because Valkey did not answer.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// lockReleaseFailures counts the releases that Valkey did not answer. Valkey frees these locks at their TTL.
	lockReleaseFailures = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemStorage,
			Name:           "lock_release_failures_total",
			Help:           "The releases of the lock of a resource that Valkey did not answer: Valkey frees it at its TTL.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// lockExpired counts the releases that found the lock of another holder, or no lock: the TTL ended the hold.
	lockExpired = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemStorage,
			Name:           "lock_expired_total",
			Help:           "The holds of the lock of a resource that the TTL ended before the release.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// registerMetricsOnce adds the metrics to the registry once.
	registerMetricsOnce sync.Once
)

// RegisterMetrics adds the metrics of the locks to the registry of /metrics. A second call does nothing.
func RegisterMetrics() {
	registerMetricsOnce.Do(func() {
		legacyregistry.MustRegister(lockWait, lockHold, lockFallbacks, lockReleaseFailures, lockExpired)
	})
}

// RegisterSeries adds the series of the counters of the resource at 0, after RegisterMetrics.
func RegisterSeries(resource string) {
	lockFallbacks.WithLabelValues(resource)
	lockReleaseFailures.WithLabelValues(resource)
	lockExpired.WithLabelValues(resource)
}
