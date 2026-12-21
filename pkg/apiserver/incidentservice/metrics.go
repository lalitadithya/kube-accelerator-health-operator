package incidentservice

import (
	"errors"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

const (
	// metricsNamespace is the namespace of the metrics of the service.
	metricsNamespace = "accelerator_health"
	// metricsSubsystem is the subsystem of the metrics of the service.
	metricsSubsystem = "incident_service"
)

// The reasons of a lost IncidentReport, in the metric lostReports.
const (
	// lostCancelled is a report that the reply stopped after the write of an Incident.
	lostCancelled = "cancelled"
	// lostFailed is a report whose create or conversion failed.
	lostFailed = "failed"
)

// The results of the write of the Incident of a node, in the metric incidentWrites.
const (
	// writeCreated is a write that created the Incident.
	writeCreated = "created"
	// writeUpdated is a write that updated the Incident.
	writeUpdated = "updated"
	// writeUnchanged is a write that changed nothing.
	writeUnchanged = "unchanged"
	// writeNoNode is a write for a Node that does not exist.
	writeNoNode = "no_node"
	// writeEarlierNode is a write to the Incident of an earlier Node with the same name.
	writeEarlierNode = "earlier_node"
	// writeDeleted is a write for a deleted Incident, which waits for its finalizers.
	writeDeleted = "deleted"
	// writeTooLarge is a write of an Incident that is too large for the storage.
	writeTooLarge = "too_large"
	// writeInvalid is a write of an Incident that the check of the service or the validation of the API refuses.
	writeInvalid = "invalid"
	// writeFailed is a write that failed with another error.
	writeFailed = "error"
)

// statusOther is the label of a status that the proto does not name.
const statusOther = "other"

var (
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
			"no_node, earlier_node, deleted, too_large, invalid or error.",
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

	// registerMetrics registers the metrics once.
	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics to the registry of /metrics, with each label value at 0; a second call does nothing.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(lostReports, incidentsReceived, incidentWrites, impactChanges)

		for _, reason := range []string{lostCancelled, lostFailed} {
			lostReports.WithLabelValues(reason)
		}

		for _, result := range []string{writeCreated, writeUpdated, writeUnchanged, writeNoNode, writeEarlierNode,
			writeDeleted, writeTooLarge, writeInvalid, writeFailed} {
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

// writeError returns the label of the result of a write that failed with err.
func writeError(err error) string {
	switch {
	case errors.Is(err, ErrNoNode):
		return writeNoNode
	case errors.Is(err, ErrEarlierNode):
		return writeEarlierNode
	case errors.Is(err, ErrDeleted):
		return writeDeleted
	case apierrors.IsRequestEntityTooLargeError(err):
		return writeTooLarge
	case errors.Is(err, ErrRefused), apierrors.IsInvalid(err):
		return writeInvalid
	default:
		return writeFailed
	}
}
