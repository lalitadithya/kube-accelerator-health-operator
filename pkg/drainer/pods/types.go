package pods

import (
	corev1 "k8s.io/api/core/v1"
)

// The results of an eviction, in the metric evictions.
const (
	// evictionEvicted is the result of an eviction that the API server accepts.
	evictionEvicted = "evicted"
	// evictionPDBBlocked is the result of an eviction that a PodDisruptionBudget refuses.
	evictionPDBBlocked = "pdb_blocked"
	// evictionThrottled is the result of an eviction that the API server refuses with 429 for its load.
	evictionThrottled = "throttled"
	// evictionNotFound is the result of an eviction of a pod that is gone.
	evictionNotFound = "not_found"
	// evictionError is the result of an eviction that fails for another cause.
	evictionError = "error"
)

// PodFilter selects the pods of the drain mode of an action.
// NVSentinel: node-drainer/pkg/informers/informers.go: PodFilter
type PodFilter func(*corev1.Pod) bool

// claimedDriver is a DRA driver of the kind that a claim of the pod uses, with a description for errors.
// NVSentinel: node-drainer/pkg/informers/informers.go: claimedDriver
type claimedDriver struct {
	// driver is the name of the DRA driver.
	driver string
	// description describes the claim of the driver for the errors.
	description string
}
