package incidentservice

// This file is the metrics of the incident service, on /metrics of the apiserver. The names have the prefix
// accelerator_health_incident_service_. No label has a node name: the cardinality must not grow with the fleet.

import (
	"errors"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// The namespace and the subsystem of the metrics of the service.
const (
	metricsNamespace = "accelerator_health"
	metricsSubsystem = "incident_service"
)

// The reasons of a lost IncidentReport, in the metric lostReports.
const (
	// lostCancelled is a report that the reply stopped: the incident path wrote an Incident, and the report path had
	// not created the report yet.
	lostCancelled = "cancelled"
	// lostFailed is a report whose create or conversion failed.
	lostFailed = "failed"
)

// The results of the write of the Incident of a node, in the metric incidentWrites.
const (
	writeCreated     = "created"
	writeUpdated     = "updated"
	writeUnchanged   = "unchanged"
	writeNoNode      = "no_node"
	writeEarlierNode = "earlier_node"
	writeDeleted     = "deleted"
	writeTooLarge    = "too_large"
	writeInvalid     = "invalid"
	writeRuleError   = "rule_error"
	writeFailed      = "error"
)

// statusOther is the label of a status that the proto does not name.
const statusOther = "other"

var (
	// droppedIncidents counts the incidents that the safeguards dropped, by reason: info, dry-run, no-rule or
	// breaker-tripped.
	droppedIncidents = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace:      metricsNamespace,
		Subsystem:      metricsSubsystem,
		Name:           "dropped_incidents_total",
		Help:           "The incidents that the safeguards of the incident service dropped, by reason.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"reason"})

	// lostReports counts the IncidentReports that the report path did not create, by reason: cancelled or failed.
	lostReports = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lost_reports_total",
		Help: "The IncidentReports that the incident service did not create, by reason: cancelled, when the reply " +
			"after the write of an Incident stopped the report, or failed.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"reason"})

	// incidentsReceived counts the incidents of the valid batches, by status.
	// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: healthEventsReceived
	incidentsReceived = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace:      metricsNamespace,
		Subsystem:      metricsSubsystem,
		Name:           "incidents_received_total",
		Help:           "The incidents of the valid batches of the incident service, by status.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"status"})

	// incidentWrites counts the writes of the Incident of each node of a batch, by result.
	// NVSentinel: platform-connectors/pkg/connectors/store/store_connector.go: storeBatches
	incidentWrites = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "incident_writes_total",
		Help: "The writes of the Incident of each node of a batch, by result: created, updated, unchanged, " +
			"no_node, earlier_node, deleted, too_large, invalid, rule_error or error.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"result"})

	// impactChanges counts the impacts whose state a write changed: the changes that the secondary limit counts.
	// NVSentinel: platform-connectors/pkg/connectors/nodehealth/connector.go: nodeHealthWrites
	impactChanges = metrics.NewCounter(&metrics.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "impact_changes_total",
		Help: "The impacts whose state a write of the incident service changed: an impact that opened, or that " +
			"resolved.",
		StabilityLevel: metrics.ALPHA,
	})

	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics of the incident service to the registry of /metrics. Each reason and result starts
// at 0, so that an alert sees the first lost report or the first failed write. A second call does nothing.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(droppedIncidents, lostReports, incidentsReceived, incidentWrites, impactChanges)

		for _, reason := range []string{dropInfo, dropDryRun, dropNoRule, dropBreakerTripped} {
			droppedIncidents.WithLabelValues(reason)
		}

		for _, reason := range []string{lostCancelled, lostFailed} {
			lostReports.WithLabelValues(reason)
		}

		for _, result := range []string{writeCreated, writeUpdated, writeUnchanged, writeNoNode, writeEarlierNode,
			writeDeleted, writeTooLarge, writeInvalid, writeRuleError, writeFailed} {
			incidentWrites.WithLabelValues(result)
		}
	})
}

// countReceived counts the incidents of a valid batch by status.
func countReceived(incidents []*incidentv1.Incident) {
	for _, incident := range incidents {
		status := incident.GetStatus().String()
		if _, named := incidentv1.IncidentStatus_value[status]; !named {
			status = statusOther
		}

		incidentsReceived.WithLabelValues(status).Inc()
	}
}

// writeResult returns the label of the result of the write of a node, from its result and its error.
func writeResult(result nodeWrite, err error) string {
	switch {
	case err != nil:
		return writeError(err)
	case result.created:
		return writeCreated
	case result.written:
		return writeUpdated
	default:
		return writeUnchanged
	}
}

// writeError returns the label of the result of a write that failed with err.
func writeError(err error) string {
	switch {
	case errors.Is(err, ErrNoNode):
		return writeNoNode
	case errors.Is(err, ErrEarlierNode):
		return writeEarlierNode
	case errors.Is(err, ErrDeleted):
		return writeDeleted
	case errors.Is(err, ErrRuleEvaluation):
		return writeRuleError
	case apierrors.IsRequestEntityTooLargeError(err):
		return writeTooLarge
	case apierrors.IsInvalid(err):
		return writeInvalid
	default:
		return writeFailed
	}
}
