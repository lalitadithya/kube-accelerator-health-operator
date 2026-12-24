package podutil

import (
	"time"

	corev1 "k8s.io/api/core/v1"
)

// NextTimeLimit returns the first time after now when a drain of the whole node stops to wait for the pod, or false.
func NextTimeLimit(pod *corev1.Pod, notReadyTimeout time.Duration, now time.Time) (time.Time, bool) {
	var limits []time.Time

	if pod.DeletionTimestamp != nil {
		limits = append(limits, pod.DeletionTimestamp.Time)
	}

	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionFalse {
			limits = append(limits, condition.LastTransitionTime.Add(notReadyTimeout))
		}
	}

	return firstAfter(now, limits)
}

// NextOverdueTime returns the first time after now when a deleted pod of pods becomes overdue after timeout, or false.
func NextOverdueTime(pods []*corev1.Pod, timeout time.Duration, now time.Time) (time.Time, bool) {
	var limits []time.Time

	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			limits = append(limits, overdueAt(pod, timeout))
		}
	}

	return firstAfter(now, limits)
}

// OverduePods returns the deleted pods of pods that stay longer than timeout after the end of their grace period.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.CheckIfObservedPodsAreEvictedInImmediateMode
func OverduePods(pods []*corev1.Pod, timeout time.Duration, now time.Time) []*corev1.Pod {
	var overdue []*corev1.Pod

	for _, pod := range pods {
		if pod.DeletionTimestamp != nil && now.After(overdueAt(pod, timeout)) {
			overdue = append(overdue, pod)
		}
	}

	return overdue
}

// overdueAt returns the time timeout after the end of the grace period of a deleted pod, which is its deletion time.
func overdueAt(pod *corev1.Pod, timeout time.Duration) time.Time {
	return pod.DeletionTimestamp.Add(timeout)
}

// firstAfter returns the first of limits after now, and false when no limit comes after now.
func firstAfter(now time.Time, limits []time.Time) (time.Time, bool) {
	var first time.Time

	for _, limit := range limits {
		isAhead := limit.After(now)
		isFirst := first.IsZero() || limit.Before(first)

		if isAhead && isFirst {
			first = limit
		}
	}

	return first, !first.IsZero()
}
