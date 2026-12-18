package v1alpha1

import (
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NVSentinel: store-client/pkg/datastore/nodestore.go: QuarantineStatus.Holds

// QuarantineHolds reports whether the quarantine of an Incident with conditions holds its node. The condition
// Quarantined is then True, or False with the reason Paused while the release waits for the validation of the node.
// The stages after the quarantine act only while it holds.
func QuarantineHolds(conditions []metav1.Condition) bool {
	condition := meta.FindStatusCondition(conditions, ConditionQuarantined)

	return condition != nil && (condition.Status == metav1.ConditionTrue ||
		(condition.Status == metav1.ConditionFalse && condition.Reason == ReasonPaused))
}

// StageCondition returns the condition conditionType of a stage for incident, with status, reason and message. Its
// observed generation is the generation of incident that the stage read. It keeps the last transition time while the
// status does not change.
func StageCondition(incident *Incident, conditionType string, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	conditions := slices.Clone(incident.Status.Conditions)

	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               conditionType,
		Status:             status,
		ObservedGeneration: incident.Generation,
		Reason:             reason,
		Message:            message,
	})

	return *meta.FindStatusCondition(conditions, conditionType)
}

// RuleSetName returns the name of the rule set of a rule of a policy: the policy name and the rule name, such as
// gpu-nodes/default. The status of an Incident records it.
func RuleSetName(policy, rule string) string {
	return policy + "/" + rule
}

// TargetNodeNames returns the nodes that the ValidationRequest targets by name.
func (vr *ValidationRequest) TargetNodeNames() []string {
	var names []string

	for _, target := range vr.Spec.Targets {
		if target.Name != "" {
			names = append(names, target.Name)
		}
	}

	return names
}

// IncidentResolved reports whether every failure of spec is resolved: no entry has the status True or Unknown.
func IncidentResolved(spec *IncidentSpec) bool {
	return !slices.ContainsFunc(spec.Incidents, func(entry IncidentEntry) bool {
		return entry.Status != metav1.ConditionFalse
	})
}

// ConditionReason returns the reason of the condition conditionType: the state of a stage, such as InProgress or
// Succeeded. It returns "" when the stage has no condition yet.
func ConditionReason(conditions []metav1.Condition, conditionType string) string {
	if condition := meta.FindStatusCondition(conditions, conditionType); condition != nil {
		return condition.Reason
	}

	return ""
}

// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.fullyDrainedInSession

// FullDrain reports whether the drain of the Incident with status moved the pods of the whole node. Then the reason of
// Drained is Succeeded, and the drain has no device. A partial or stopped drain, or a drain that did not end, is not a
// full drain. The core validates a node only after a full drain.
func FullDrain(status *IncidentStatus) bool {
	if ConditionReason(status.Conditions, ConditionDrained) != ReasonSucceeded {
		return false
	}

	return status.Drain == nil || len(status.Drain.Devices) == 0
}
