package v1alpha1

import (
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// StageCondition returns the condition conditionType of a stage at the generation of incident that the stage read.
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

// RuleSetName returns the name of a rule of a policy in the status of an Incident, such as gpu-nodes/default.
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

// IncidentResolved reports whether every fault of spec is resolved: each impact of each entry is resolved.
func IncidentResolved(spec *IncidentSpec) bool {
	return !slices.ContainsFunc(spec.Incidents, func(entry IncidentEntry) bool { return EntryOpen(&entry) })
}

// EntryOpen reports whether a fault of entry is open: an impact of the entry is not resolved.
func EntryOpen(entry *IncidentEntry) bool {
	return slices.ContainsFunc(entry.Impact, func(impact Impact) bool { return !impact.Resolved })
}

// NodeName returns the name of the Node of spec, from its nodeMeta, or empty when spec has no nodeMeta.
func NodeName(spec *IncidentSpec) string {
	if spec.NodeMeta == nil {
		return ""
	}

	return spec.NodeMeta.Name
}

// ConditionReason returns the reason of the condition conditionType, such as InProgress, or "" with no condition.
func ConditionReason(conditions []metav1.Condition, conditionType string) string {
	if condition := meta.FindStatusCondition(conditions, conditionType); condition != nil {
		return condition.Reason
	}

	return ""
}
