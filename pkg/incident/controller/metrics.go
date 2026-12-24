package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// labelNode is the label of the node of an Incident.
const labelNode = "node"

var (
	// deletions counts the Incidents that a TTL rule deleted.
	// NVSentinel: janitor/pkg/metrics/metrics.go: ttlDeletionsTotal
	deletions = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_ttl_incident_deletions_total",
		Help: "The Incidents that a TTL rule of the incident controller deleted.",
	})

	// drainStart is the start of the drain of each node whose drain runs.
	// NVSentinel: node-drainer/pkg/metrics/metrics.go: NodeDrainAwaitingCompletionEventTimestamp
	drainStart = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_incident_drain_start_time_seconds",
			Help: "The Unix time of the last transition of the Drained condition of the node, while its drain runs.",
		},
		[]string{labelNode},
	)

	// openFailureStart is the creation of the Incident of each node with an open entry.
	openFailureStart = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_incident_open_failure_start_time_seconds",
			Help: "The Unix time of the creation of the Incident of the node, while the Incident has an open entry.",
		},
		[]string{labelNode},
	)
)

// init registers the metrics of the controller.
func init() {
	metrics.Registry.MustRegister(deletions, drainStart, openFailureStart)
}

// setGauges sets the gauges of the node of the Incident: a drain that runs and an open entry; else it deletes them.
func setGauges(incident *incidentv1alpha1.Incident) {
	drained := meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionDrained)
	if drained != nil && drained.Reason == incidentv1alpha1.ReasonInProgress {
		drainStart.WithLabelValues(incident.Name).Set(float64(drained.LastTransitionTime.Unix()))
	} else {
		drainStart.DeleteLabelValues(incident.Name)
	}

	if incidentv1alpha1.IncidentResolved(&incident.Spec) {
		openFailureStart.DeleteLabelValues(incident.Name)
	} else {
		openFailureStart.WithLabelValues(incident.Name).Set(float64(incident.CreationTimestamp.Unix()))
	}
}

// deleteGauges deletes the gauges of the node of an Incident that is gone.
func deleteGauges(nodeName string) {
	drainStart.DeleteLabelValues(nodeName)
	openFailureStart.DeleteLabelValues(nodeName)
}
