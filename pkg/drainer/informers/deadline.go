package informers

// This file finds when the pods of a drain cross a time limit. A change of a pod queues the next pass of a drain, so
// a drain needs no poll. No change comes when a pod only crosses a time limit, so the pass asks for a requeue then.

import (
	"time"

	v1 "k8s.io/api/core/v1"
)

// defaultGracePeriod is the grace period of a pod with no terminationGracePeriodSeconds, the default of the API.
const defaultGracePeriod = 30 * time.Second

// NextTimeLimit returns the first time after now when the pod crosses a time limit of a drain, and false when no
// limit comes. A deleted pod crosses the end of its grace period: a drain of the whole node then ignores it, and the
// mode Evict deletes it. In a drain of the whole node, a pod that is not ready crosses notReadyTimeout, and the drain
// then ignores it.
func NextTimeLimit(pod *v1.Pod, fullDrain bool, now time.Time) (time.Time, bool) {
	var limits []time.Time

	if pod.DeletionTimestamp != nil {
		limits = append(limits, pod.DeletionTimestamp.Add(gracePeriod(pod)))
	}

	if fullDrain {
		for _, condition := range pod.Status.Conditions {
			if condition.Type == v1.PodReady && condition.Status == v1.ConditionFalse {
				limits = append(limits, condition.LastTransitionTime.Add(notReadyTimeout))
			}
		}
	}

	var next time.Time

	for _, limit := range limits {
		if limit.After(now) && (next.IsZero() || limit.Before(next)) {
			next = limit
		}
	}

	return next, !next.IsZero()
}

// EvictionOverdue reports whether a pod of pods stays longer than its grace period and timeout after its deletion.
// CheckIfObservedPodsAreEvictedInImmediateMode then deletes the pods.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.CheckIfObservedPodsAreEvictedInImmediateMode
func EvictionOverdue(pods []*v1.Pod, timeout time.Duration, now time.Time) bool {
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil && now.After(pod.DeletionTimestamp.Add(gracePeriod(pod)).Add(timeout)) {
			return true
		}
	}

	return false
}

// gracePeriod returns the termination grace period of the pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.CheckIfObservedPodsAreEvictedInImmediateMode
func gracePeriod(pod *v1.Pod) time.Duration {
	if pod.Spec.TerminationGracePeriodSeconds != nil {
		return time.Duration(*pod.Spec.TerminationGracePeriodSeconds) * time.Second
	}

	return defaultGracePeriod
}
