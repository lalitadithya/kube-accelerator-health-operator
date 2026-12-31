package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

var (
	// requestsStarted counts the ValidationRequests that got their first phase.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: ValidationRequestsTotal
	requestsStarted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_validation_requests_total",
		Help: "The ValidationRequests that the validation controller started: the record of their first phase.",
	})

	// requestsCompleted counts the ValidationRequests that ended, by status: success or failure.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: ValidationRequestsCompletedTotal
	requestsCompleted = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_validation_requests_completed_total",
			Help: "The ValidationRequests that ended, by status: success for the phase Succeeded, failure for Failed.",
		},
		[]string{"status"},
	)

	// requestsDuration is the time from the start of a ValidationRequest to its end, by status.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: ValidationRequestsDurationSeconds
	requestsDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "accelerator_health_validation_requests_duration_seconds",
			Help:    "The time from the start of a ValidationRequest to its end, by status: success or failure.",
			Buckets: prometheus.ExponentialBuckets(10, 2, 10),
		},
		[]string{"status"},
	)
)

// init registers the metrics of the ValidationRequests, with each status of an ended request at 0.
func init() {
	metrics.Registry.MustRegister(requestsStarted, requestsCompleted, requestsDuration)

	requestsCompleted.WithLabelValues(sharedtypes.MetricsValueSuccess)
	requestsCompleted.WithLabelValues(sharedtypes.MetricsValueFailure)
}

// countPhase counts a status write of a ValidationRequest that changes its phase from before to status.
func countPhase(before, status *incidentv1alpha1.ValidationRequestStatus) {
	if before.Phase == status.Phase {
		return
	}

	if before.Phase == "" {
		requestsStarted.Inc()
	}

	var result string

	switch status.Phase {
	case incidentv1alpha1.ValidationPhaseSucceeded:
		result = sharedtypes.MetricsValueSuccess
	case incidentv1alpha1.ValidationPhaseFailed:
		result = sharedtypes.MetricsValueFailure
	case incidentv1alpha1.ValidationPhasePending, incidentv1alpha1.ValidationPhaseRunning:
		return
	default:
		return
	}

	requestsCompleted.WithLabelValues(result).Inc()

	if status.StartTime != nil && status.CompletionTime != nil {
		duration := status.CompletionTime.Sub(status.StartTime.Time).Seconds()
		requestsDuration.WithLabelValues(result).Observe(duration)
	}
}
