package informers

// This file is the metrics of the pod actions of the drain, on /metrics of the drainer pods: the evictions by result,
// and the deletions after the timeout of a drain by namespace. The scale tests of NVSentinel group the deletions by
// namespace, so the metric keeps that label. No label has a node or a pod name.

import (
	"github.com/prometheus/client_golang/prometheus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// The results of an eviction, in the metric evictions.
const (
	evictionEvicted    = "evicted"
	evictionPDBBlocked = "pdb_blocked"
	evictionNotFound   = "not_found"
	evictionError      = "error"
)

var (
	// evictions counts the eviction requests of the drain, by result: evicted, pdb_blocked when a
	// PodDisruptionBudget refuses it, not_found, or error.
	// NVSentinel: node-drainer/pkg/metrics/metrics.go: processingErrors
	evictions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "accelerator_health_drainer_pod_evictions_total",
		Help: "The eviction requests of the drain, by result: evicted, pdb_blocked, not_found or error.",
	}, []string{"result"})

	// forceDeletions counts the pods that the drain deleted after the timeout of the mode DeleteAfterTimeout, by
	// namespace.
	// NVSentinel: node-drainer/pkg/metrics/metrics.go: forceDeletePodsAfterTimeout
	forceDeletions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "accelerator_health_drainer_pod_force_deletions_total",
		Help: "The pods that the drain deleted after the timeout of the mode DeleteAfterTimeout, by namespace.",
	}, []string{"namespace"})
)

func init() {
	metrics.Registry.MustRegister(evictions, forceDeletions)
}

// evictionResult returns the label of the result of an eviction request with err.
func evictionResult(err error) string {
	switch {
	case err == nil:
		return evictionEvicted
	case apierrors.IsNotFound(err):
		return evictionNotFound
	case apierrors.IsTooManyRequests(err):
		return evictionPDBBlocked
	default:
		return evictionError
	}
}
