package validation

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var (
	// requestsStarted counts the ValidationRequests that got their first phase.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: ValidationRequestsTotal
	requestsStarted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_validation_requests_total",
		Help: "The ValidationRequests that the lifecycle controller started: the record of their first phase.",
	})

	// requestsCompleted counts the ValidationRequests that ended, by phase: Succeeded or Failed.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: ValidationRequestsCompletedTotal
	requestsCompleted = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_validation_requests_completed_total",
			Help: "The ValidationRequests that ended, by phase: Succeeded or Failed.",
		},
		[]string{"phase"},
	)

	// requestsDuration is the time from the start of a ValidationRequest to its end, by phase.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: ValidationRequestsDurationSeconds
	requestsDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "accelerator_health_validation_requests_duration_seconds",
			Help:    "The time from the start of a ValidationRequest to its end, by phase: Succeeded or Failed.",
			Buckets: prometheus.ExponentialBuckets(10, 2, 11),
		},
		[]string{"phase"},
	)
)

// init registers the metrics of the ValidationRequests.
func init() {
	metrics.Registry.MustRegister(requestsStarted, requestsCompleted, requestsDuration)
}

// countPhase counts a status write of a ValidationRequest that changes its phase from before to status.
func countPhase(before, status *incidentv1alpha1.ValidationRequestStatus) {
	if before.Phase == status.Phase {
		return
	}

	if before.Phase == "" {
		requestsStarted.Inc()
	}

	ended := status.Phase == incidentv1alpha1.ValidationPhaseSucceeded ||
		status.Phase == incidentv1alpha1.ValidationPhaseFailed
	if !ended {
		return
	}

	requestsCompleted.WithLabelValues(string(status.Phase)).Inc()

	if status.StartTime != nil && status.CompletionTime != nil {
		duration := status.CompletionTime.Sub(status.StartTime.Time).Seconds()
		requestsDuration.WithLabelValues(string(status.Phase)).Observe(duration)
	}
}
