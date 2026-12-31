package pods

import (
	"github.com/prometheus/client_golang/prometheus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	// evictions counts the eviction requests of the drain, by result.
	// NVSentinel: node-drainer/pkg/metrics/metrics.go: ProcessingErrors
	evictions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_drainer_pod_evictions_total",
			Help: "The eviction requests of the drain, by result: evicted, pdb_blocked, throttled, not_found or error.",
		},
		[]string{"result"},
	)

	// forceDeletions counts the pods that the drain force-deleted, by the namespace of the pod.
	forceDeletions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_drainer_pod_force_deletions_total",
			Help: "The pods that the drain force-deleted, by the namespace of the pod: the pods of the mode " +
				"DeleteAfterTimeout after its timeout, and the pods of a step of the mode Evict when one of them is overdue.",
		},
		[]string{"workload_namespace"},
	)

	// drainTimeouts counts the drain reconciles of the mode DeleteAfterTimeout that reached the timeout.
	// NVSentinel: node-drainer/pkg/metrics/metrics.go: NodeDrainTimeoutReached
	drainTimeouts = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_drainer_force_delete_timeouts_total",
		Help: "The drain reconciles of the mode DeleteAfterTimeout that reached the timeout, and force-deleted the pods " +
			"that were left on the node.",
	})
)

// init registers the metrics of the drain with the registry of controller-runtime, with each eviction result at 0.
func init() {
	metrics.Registry.MustRegister(evictions, forceDeletions, drainTimeouts)

	evictions.WithLabelValues(evictionEvicted)
	evictions.WithLabelValues(evictionPDBBlocked)
	evictions.WithLabelValues(evictionThrottled)
	evictions.WithLabelValues(evictionNotFound)
	evictions.WithLabelValues(evictionError)
}

// evictionResult returns the label of the result of an eviction request that failed with err.
func evictionResult(err error) string {
	switch {
	case apierrors.IsNotFound(err):
		return evictionNotFound
	case budgetRefusal(err):
		return evictionPDBBlocked
	case apierrors.IsTooManyRequests(err):
		return evictionThrottled
	default:
		return evictionError
	}
}
