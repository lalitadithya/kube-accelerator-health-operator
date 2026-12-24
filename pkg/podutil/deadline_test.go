package podutil

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var _ = Describe("The time limits of the pods of a drain", func() {
	It("give no requeue when the limit passed", func() {
		now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: new(metav1.NewTime(now.Add(-time.Minute)))}}

		_, ok := NextTimeLimit(pod, 5*time.Minute, now)
		Expect(ok).To(BeFalse())
	})
})
