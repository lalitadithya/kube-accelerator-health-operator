package validation

// This file is the metrics of the ValidationRequests, on /metrics of the lifecycle pods: the requests that start, the
// requests that end by phase, and their duration. The controller counts them when it records a new phase.

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var (
	// requestsStarted counts the ValidationRequests that got their first phase.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: validationRequestsTotal
	requestsStarted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_validation_requests_total",
		Help: "The ValidationRequests that the lifecycle controller started: the record of their first phase.",
	})

	// requestsCompleted counts the ValidationRequests that ended, by phase: Succeeded or Failed.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: validationRequestsCompletedTotal
	requestsCompleted = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "accelerator_health_validation_requests_completed_total",
		Help: "The ValidationRequests that ended, by phase: Succeeded or Failed.",
	}, []string{"phase"})

	// requestsDuration is the time from the start of a ValidationRequest to its end, by phase.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: validationRequestsDuration
	requestsDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "accelerator_health_validation_requests_duration_seconds",
		Help:    "The time from the start of a ValidationRequest to its end, by phase: Succeeded or Failed.",
		Buckets: prometheus.ExponentialBuckets(10, 2, 11),
	}, []string{"phase"})
)

func init() {
	metrics.Registry.MustRegister(requestsStarted, requestsCompleted, requestsDuration)
}

// countPhase counts a record of a ValidationRequest that changes its phase from before to status.
func countPhase(before, status *v1alpha1.ValidationRequestStatus) {
	if before.Phase == status.Phase {
		return
	}

	if before.Phase == "" {
		requestsStarted.Inc()
	}

	if status.Phase != v1alpha1.ValidationPhaseSucceeded && status.Phase != v1alpha1.ValidationPhaseFailed {
		return
	}

	requestsCompleted.WithLabelValues(string(status.Phase)).Inc()

	if status.StartTime != nil && status.CompletionTime != nil {
		requestsDuration.WithLabelValues(string(status.Phase)).Observe(
			status.CompletionTime.Sub(status.StartTime.Time).Seconds())
	}
}
