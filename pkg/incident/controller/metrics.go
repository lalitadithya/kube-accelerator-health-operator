package controller

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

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

	// entryUnresolved is 1 for each entry type and reason of each node with an unresolved impact.
	entryUnresolved = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_incident_entry_unresolved",
			Help: "1 for each entry type and impact reason of the Incident of the node with an unresolved impact.",
		},
		[]string{labelNode, "type", "reason"},
	)

	// pipelineState is 1 for the state of the pipeline of each quarantined node.
	pipelineState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_incident_state",
			Help: "1 for the state of the pipeline of the node: the latest stage condition at the generation of " +
				"Quarantined, while Quarantined is True.",
		},
		[]string{labelNode, "state"},
	)
)

// init registers the metrics of the controller.
func init() {
	metrics.Registry.MustRegister(deletions, drainStart, remediationFailed, entryUnresolved, pipelineState)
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

// setEntriesUnresolved sets the gauge of each entry type and reason with an unresolved impact, and deletes the others.
func setEntriesUnresolved(incident *incidentv1alpha1.Incident) {
	entryUnresolved.DeletePartialMatch(prometheus.Labels{labelNode: incident.Name})

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			if !impact.Resolved {
				entryUnresolved.WithLabelValues(incident.Name, string(entry.Type), impact.Reason).Set(1)
			}
		}
	}
}

// setState sets the gauge of the state of the pipeline of the Incident, and deletes the gauge of another state.
func setState(incident *incidentv1alpha1.Incident) error {
	pipelineState.DeletePartialMatch(prometheus.Labels{labelNode: incident.Name})

	current, err := incidentv1alpha1.NodeStateOf(incident)
	if err != nil {
		return fmt.Errorf("failed to find the state of the pipeline: %w", err)
	}

	if current != "" {
		pipelineState.WithLabelValues(incident.Name, string(current)).Set(1)
	}

	return nil
}

// setGauges sets the gauges of the node of incident from incident.
func setGauges(incident *incidentv1alpha1.Incident) error {
	setDrainStart(incident)
	setRemediationFailed(incident)
	setEntriesUnresolved(incident)

	return setState(incident)
}

// deleteGauges deletes the gauges of the node of an Incident that is gone.
func deleteGauges(nodeName string) {
	drainStart.DeleteLabelValues(nodeName)
	remediationFailed.DeleteLabelValues(nodeName)
	entryUnresolved.DeletePartialMatch(prometheus.Labels{labelNode: nodeName})
	pipelineState.DeletePartialMatch(prometheus.Labels{labelNode: nodeName})
}
