package v1alpha1

import (
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// QuarantineHolds reports whether the quarantine of an Incident with the given conditions holds its node: the
// condition Quarantined is True, or it is False with the reason Paused, while the Incident is resolved and the node
// completes its validation. The stages after the quarantine act only while it holds.
func QuarantineHolds(conditions []metav1.Condition) bool {
	condition := meta.FindStatusCondition(conditions, ConditionQuarantined)

	return condition != nil && (condition.Status == metav1.ConditionTrue ||
		(condition.Status == metav1.ConditionFalse && condition.Reason == ReasonPaused))
}

// StageCondition returns the condition of a stage of the pipeline, of the type conditionType, for the Incident, with
// status, reason and message, and the generation of the Incident that the stage read. It keeps the time of the last
// transition of the condition while its status stays.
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

// RuleSetName returns the name of the rule set of a rule of a policy: the name of the policy and the name of the rule,
// such as gpu-nodes/default. The status of an Incident records it, and the order of the names breaks the ties of the
// priorities of the rules.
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

// IncidentResolved reports whether every failure of spec is resolved: no entry is open, or Unknown.
func IncidentResolved(spec *IncidentSpec) bool {
	return !slices.ContainsFunc(spec.Incidents, func(entry IncidentEntry) bool {
		return entry.Status != metav1.ConditionFalse
	})
}

// ConditionReason returns the reason of the condition of the given type, which is the state of a stage of the
// pipeline, such as InProgress or Succeeded. It returns "" when the stage has no condition yet.
func ConditionReason(conditions []metav1.Condition, conditionType string) string {
	if condition := meta.FindStatusCondition(conditions, conditionType); condition != nil {
		return condition.Reason
	}

	return ""
}

// QuarantineEnd describes how the quarantine of an Incident with the given conditions ended, for the message of a
// stage that the end cancels: someone else ended the quarantine, the Node was deleted, or the quarantine stage released
// the node.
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

// NodeDeleted reports whether the quarantine of an Incident with the given conditions ended because its Node was
// deleted: the condition Quarantined is False, with the reason NodeDeleted. The stages then delete their requests, as
// the garbage collector deletes the requests that a Node owns in NVSentinel.
func NodeDeleted(conditions []metav1.Condition) bool {
	return meta.IsStatusConditionFalse(conditions, ConditionQuarantined) &&
		ConditionReason(conditions, ConditionQuarantined) == ReasonNodeDeleted
}

// FullDrain reports whether the drain of the Incident with the given status moved the pods of the whole node: the
// condition Drained is True, and the drain section has no device. A partial drain, a drain that did not run, and a
// drain that was cancelled or stopped are not full drains. A node is validated only after a full drain, as
// fault-quarantine validates a node only when an event of its quarantine session completed a full drain.
func FullDrain(status *IncidentStatus) bool {
	if ConditionReason(status.Conditions, ConditionDrained) != ReasonSucceeded {
		return false
	}

	return status.Drain == nil || len(status.Drain.Devices) == 0
}
