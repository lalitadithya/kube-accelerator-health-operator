package incidentservice

// This file is the metrics of the incident service, on /metrics of the apiserver.

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// The reasons of a lost IncidentReport, in the metric lostReports.
const (
	// lostCancelled is a report that the reply stopped: the incident path wrote an Incident, and the report path had
	// not created the report yet.
	lostCancelled = "cancelled"
	// lostFailed is a report whose create failed.
	lostFailed = "failed"
)

var (
	// droppedIncidents counts the incidents that the safeguards dropped, by reason: info, dry-run, no-rule or
	// breaker-tripped.
	droppedIncidents = metrics.NewCounterVec(&metrics.CounterOpts{
		Subsystem:      "incident_service",
		Name:           "dropped_incidents_total",
		Help:           "The incidents that the safeguards of the incident service dropped, by reason.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"reason"})

	// lostReports counts the IncidentReports that the report path did not create, by reason: cancelled or failed.
	lostReports = metrics.NewCounterVec(&metrics.CounterOpts{
		Subsystem: "incident_service",
		Name:      "lost_reports_total",
		Help: "The IncidentReports that the incident service did not create, by reason: cancelled, when the reply " +
			"after the write of an Incident stopped the report, or failed.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"reason"})

	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics of the incident service to the registry of /metrics. A second call does nothing.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(droppedIncidents, lostReports)
	})
}
