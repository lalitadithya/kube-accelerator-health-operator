package validation

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The metrics of the ValidationRequests", func() {
	It("count a request at its first phase, and at its end by phase with its duration", func() {
		succeeded := requestsCompleted.WithLabelValues(string(v1alpha1.ValidationPhaseSucceeded))
		durations := func() uint64 {
			metric := &dto.Metric{}
			Expect(requestsDuration.WithLabelValues(string(v1alpha1.ValidationPhaseSucceeded)).(prometheus.Metric).
				Write(metric)).To(Succeed())

			return metric.GetHistogram().GetSampleCount()
		}
		before := []float64{testutil.ToFloat64(requestsStarted), testutil.ToFloat64(succeeded)}
		beforeDurations := durations()

		start := metav1.NewTime(time.Now().Add(-time.Minute))
		end := metav1.Now()
		pending := &v1alpha1.ValidationRequestStatus{Phase: v1alpha1.ValidationPhasePending}
		running := &v1alpha1.ValidationRequestStatus{Phase: v1alpha1.ValidationPhaseRunning, StartTime: &start}
		done := &v1alpha1.ValidationRequestStatus{Phase: v1alpha1.ValidationPhaseSucceeded, StartTime: &start,
			CompletionTime: &end}

		countPhase(&v1alpha1.ValidationRequestStatus{}, pending)
		countPhase(pending, running)
		countPhase(running, running)
		countPhase(running, done)

		Expect([]float64{testutil.ToFloat64(requestsStarted), testutil.ToFloat64(succeeded)}).To(Equal([]float64{
			before[0] + 1, before[1] + 1}))
		Expect(durations()).To(Equal(beforeDurations + 1))
	})
})
