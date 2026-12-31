package service

import (
	"errors"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

var (
	// lostReports counts the IncidentReports that the report path did not create, by reason: cancelled, late or failed.
	lostReports = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace: sharedtypes.MetricsNamespace,
			Subsystem: sharedtypes.MetricsSubsystemIncidentService,
			Name:      "lost_reports_total",
			Help: "The IncidentReports that the incident service did not create, by reason: cancelled, when the client " +
				"cancelled the call before the report; late, when the history did not end 1 second after the write of " +
				"the Incident; or failed.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"reason"},
	)

	// incidentsReceived counts the incidents of the valid calls, after the override rules.
	// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: healthEventsReceived
	incidentsReceived = metrics.NewCounter(&metrics.CounterOpts{
		Namespace:      sharedtypes.MetricsNamespace,
		Subsystem:      sharedtypes.MetricsSubsystemIncidentService,
		Name:           "incidents_received_total",
		Help:           "The incidents of the valid calls of the incident service, after the override rules.",
		StabilityLevel: metrics.ALPHA,
	})

	// incidentWrites counts the writes of the Incident of the node of a call, by result.
	// NVSentinel: platform-connectors/pkg/connectors/store/store_connector.go: batchesWritten
	incidentWrites = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace: sharedtypes.MetricsNamespace,
			Subsystem: sharedtypes.MetricsSubsystemIncidentService,
			Name:      "incident_writes_total",
			Help: "The writes of the Incident of the node of a call, by result: created, updated, unchanged, no_node, " +
				"earlier_node, deleted, invalid or error.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"result"},
	)

	// impactChanges counts the impacts whose state a write changed: the changes that the secondary limit counts.
	// NVSentinel: platform-connectors/pkg/connectors/nodehealth/connector.go: writes
	impactChanges = metrics.NewCounter(&metrics.CounterOpts{
		Namespace: sharedtypes.MetricsNamespace,
		Subsystem: sharedtypes.MetricsSubsystemIncidentService,
		Name:      "impact_changes_total",
		Help: "The impacts whose state a write of the incident service changed: an impact that opened, or that " +
			"resolved.",
		StabilityLevel: metrics.ALPHA,
	})

	// registerOnce registers the metrics once.
	registerOnce sync.Once
)

// RegisterMetrics adds the metrics to the registry of /metrics, with each label value at 0; a second call does nothing.
func RegisterMetrics() {
	registerOnce.Do(func() {
		legacyregistry.MustRegister(lostReports, incidentsReceived, incidentWrites, impactChanges)

		for _, reason := range []string{lostCancelled, lostLate, lostFailed} {
			lostReports.WithLabelValues(reason)
		}

		writeResults := []string{
			writeCreated,
			writeUpdated,
			writeUnchanged,
			writeNoNode,
			writeEarlierNode,
			writeDeleted,
			writeInvalid,
			writeFailed,
		}

		for _, result := range writeResults {
			incidentWrites.WithLabelValues(result)
		}
	})
}

// writeError returns the label of the result of a write that failed with err.
func writeError(err error) string {
	switch {
	case errors.Is(err, sharederrors.ErrNoNode):
		return writeNoNode
	case errors.Is(err, sharederrors.ErrEarlierNode):
		return writeEarlierNode
	case errors.Is(err, sharederrors.ErrDeleted):
		return writeDeleted
	case errors.Is(err, sharederrors.ErrRefused), apierrors.IsInvalid(err):
		return writeInvalid
	default:
		return writeFailed
	}
}
