package informers

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var _ = Describe("The time limits of the pods of a drain", func() {
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

	// deleted returns a pod that someone deleted at ago before now, with the grace period of the API.
	deleted := func(ago time.Duration) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: new(metav1.NewTime(now.Add(-ago)))}}
	}

	// notReady returns a pod whose condition Ready is False since ago before now.
	notReady := func(ago time.Duration) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(now.Add(-ago)),
		}}}}
	}

	DescribeTable("give a requeue at the next limit that a pod crosses",
		func(pod *corev1.Pod, fullDrain bool, want time.Duration) {
			limit, ok := NextTimeLimit(pod, fullDrain, now)
			Expect(ok).To(Equal(want > 0))

			if want > 0 {
				Expect(limit).To(Equal(now.Add(want)))
			}
		},
		Entry("a pod that runs has no limit", &corev1.Pod{}, true, time.Duration(0)),
		Entry("a deleted pod counts as stuck at the end of its grace period", deleted(10*time.Second), true,
			20*time.Second),
		Entry("a deleted pod of a partial drain has the same limit, for its forced deletion", deleted(10*time.Second),
			false, 20*time.Second),
		Entry("a pod that is not ready leaves a drain of the whole node after notReadyTimeout", notReady(time.Minute),
			true, 4*time.Minute),
		Entry("a pod that is not ready stays in a partial drain", notReady(time.Minute), false, time.Duration(0)),
		Entry("a limit that passed is no limit", deleted(time.Minute), true, time.Duration(0)),
	)

	DescribeTable("make the forced deletion of the mode Evict due after the grace period and the timeout",
		func(ago, timeout time.Duration, want bool) {
			Expect(EvictionOverdue([]*corev1.Pod{{}, deleted(ago)}, timeout, now)).To(Equal(want))
		},
		Entry("in the grace period", 10*time.Second, time.Duration(0), false),
		Entry("after the grace period", 31*time.Second, time.Duration(0), true),
		Entry("in the timeout after the grace period", 31*time.Second, time.Minute, false),
	)
})
