package podutil

import (
	"time"

	corev1 "k8s.io/api/core/v1"
)

// defaultGracePeriod is the grace period of a pod with no terminationGracePeriodSeconds, the default of the API.
const defaultGracePeriod = 30 * time.Second

// NextTimeLimit returns the first time after now when the pod crosses a time limit of a drain, and false for none.
func NextTimeLimit(pod *corev1.Pod, fullDrain bool, now time.Time) (time.Time, bool) {
	var limits []time.Time

	if pod.DeletionTimestamp != nil {
		limits = append(limits, pod.DeletionTimestamp.Add(gracePeriod(pod)))
	}

	if fullDrain {
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionFalse {
				limits = append(limits, condition.LastTransitionTime.Add(notReadyTimeout))
			}
		}
	}

	var next time.Time

	for _, limit := range limits {
		isAhead := limit.After(now)
		isFirst := next.IsZero() || limit.Before(next)

		if isAhead && isFirst {
			next = limit
		}
	}

	return next, !next.IsZero()
}

// EvictionOverdue reports whether a pod of pods stays longer than its grace period and timeout after its deletion.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.CheckIfObservedPodsAreEvictedInImmediateMode
func EvictionOverdue(pods []*corev1.Pod, timeout time.Duration, now time.Time) bool {
	for _, pod := range pods {
		if pod.DeletionTimestamp == nil {
			continue
		}

		overdueAt := pod.DeletionTimestamp.Add(gracePeriod(pod)).Add(timeout)
		if now.After(overdueAt) {
			return true
		}
	}

	return false
}

// gracePeriod returns the termination grace period of the pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.CheckIfObservedPodsAreEvictedInImmediateMode
func gracePeriod(pod *corev1.Pod) time.Duration {
	if pod.Spec.TerminationGracePeriodSeconds != nil {
		return time.Duration(*pod.Spec.TerminationGracePeriodSeconds) * time.Second
	}

	return defaultGracePeriod
}
