package v1alpha1

import (
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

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

// QuarantineEnd tells how the quarantine of an Incident with conditions ended, for the message of a stage that the
// end cancels. Someone else ended the quarantine, someone deleted the Node, or the quarantine stage released the node.
func QuarantineEnd(conditions []metav1.Condition) string {
	switch ConditionReason(conditions, ConditionQuarantined) {
	case ReasonCancelled:
		return "someone else ended the quarantine of the node"
	case ReasonNodeDeleted:
		return "the Node of the quarantine was deleted"
	default:
		return "the quarantine of the node ended"
	}
}

// NodeDeleted reports whether the quarantine of an Incident with conditions ended because someone deleted its Node:
// the condition Quarantined is False with the reason NodeDeleted. The stages then delete their requests, as the
// garbage collector deletes the requests that a Node owns in NVSentinel.
func NodeDeleted(conditions []metav1.Condition) bool {
	return meta.IsStatusConditionFalse(conditions, ConditionQuarantined) &&
		ConditionReason(conditions, ConditionQuarantined) == ReasonNodeDeleted
}

// FullDrain reports whether the drain of the Incident with status moved the pods of the whole node. Then the reason of
// Drained is Succeeded, and the drain has no device. A partial, stopped or cancelled drain is not a full drain. The
// core validates a node only after a full drain, as fault-quarantine does.
func FullDrain(status *IncidentStatus) bool {
	if ConditionReason(status.Conditions, ConditionDrained) != ReasonSucceeded {
		return false
	}

	return status.Drain == nil || len(status.Drain.Devices) == 0
}
