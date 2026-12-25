package controller

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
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
			Help: "The Unix time of the last transition of the Drained condition of the node, while its drain runs: " +
				"Drained is InProgress and Quarantined is True at the generation of the Incident, with no pause.",
		},
		[]string{labelNode},
	)

	// remediationFailed is the time of the failed remediation of each node whose quarantine holds.
	remediationFailed = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_incident_remediation_failed_time_seconds",
			Help: "The Unix time of the last transition of the Remediated condition of the node, while Remediated has " +
				"the reason Failed and Quarantined is True: the quarantine stage holds the node.",
		},
		[]string{labelNode},
	)

	// openFailureStart is the start of the failure of each node with an open entry.
	openFailureStart = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_incident_open_failure_start_time_seconds",
			Help: "The Unix time when the oldest open entry of the Incident of the node opened: the last transition of " +
				"its Node condition, while the Incident has an open entry.",
		},
		[]string{labelNode},
	)
)

// init registers the metrics of the controller.
func init() {
	metrics.Registry.MustRegister(deletions, drainStart, remediationFailed, openFailureStart)
}

// setDrainStart sets the gauge of a drain of the Incident that runs at its generation with no pause, or deletes it.
func setDrainStart(incident *incidentv1alpha1.Incident) {
	drainRuns := !incident.Spec.ResponsePaused &&
		stage.Reports(incident, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded) &&
		stage.Reports(incident, incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonInProgress)
	if !drainRuns {
		drainStart.DeleteLabelValues(incident.Name)

		return
	}

	drained := meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionDrained)
	drainStart.WithLabelValues(incident.Name).Set(float64(drained.LastTransitionTime.Unix()))
}

// setRemediationFailed sets the gauge of a failed remediation of a node whose quarantine holds, or deletes it.
func setRemediationFailed(incident *incidentv1alpha1.Incident) {
	remediated := meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionRemediated)

	nodeHeld := remediated != nil && remediated.Reason == incidentv1alpha1.ReasonFailed &&
		meta.IsStatusConditionTrue(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
	if !nodeHeld {
		remediationFailed.DeleteLabelValues(incident.Name)

		return
	}

	remediationFailed.WithLabelValues(incident.Name).Set(float64(remediated.LastTransitionTime.Unix()))
}

// setOpenFailureStart sets the gauge of the oldest open entry of the Incident from the conditions of node, or deletes.
func setOpenFailureStart(incident *incidentv1alpha1.Incident, node *corev1.Node) {
	var openSince time.Time

	for _, condition := range ownConditions(node.Status.Conditions) {
		openEarlier := openSince.IsZero() || condition.LastTransitionTime.Time.Before(openSince)
		if condition.Status == corev1.ConditionTrue && openEarlier {
			openSince = condition.LastTransitionTime.Time
		}
	}

	if openSince.IsZero() || incidentv1alpha1.IncidentResolved(&incident.Spec) {
		openFailureStart.DeleteLabelValues(incident.Name)

		return
	}

	openFailureStart.WithLabelValues(incident.Name).Set(float64(openSince.Unix()))
}

// deleteGauges deletes the gauges of the node of an Incident that is gone.
func deleteGauges(nodeName string) {
	drainStart.DeleteLabelValues(nodeName)
	remediationFailed.DeleteLabelValues(nodeName)
	openFailureStart.DeleteLabelValues(nodeName)
}
