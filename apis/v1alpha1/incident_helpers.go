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
// stage that the end cancels: someone else ended the quarantine, or the quarantine stage released the node.
func QuarantineEnd(conditions []metav1.Condition) string {
	if ConditionReason(conditions, ConditionQuarantined) == ReasonCancelled {
		return "someone else ended the quarantine of the node"
	}

	return "the quarantine of the node ended"
}
