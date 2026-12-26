package v1alpha1

import (
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// copyTypes are the types of the entries of the copies of the entries of each type: the next scope, same severity.
var copyTypes = map[IncidentType]IncidentType{
	IncidentTypeDeviceFailed:   IncidentTypeNodeFailed,
	IncidentTypeDeviceDegraded: IncidentTypeNodeDegraded,
}

// StageCondition returns the condition conditionType of a stage at the generation of incident that the stage read.
func StageCondition(
	incident *Incident,
	conditionType string,
	status metav1.ConditionStatus,
	reason string,
	message string,
) metav1.Condition {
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

// RuleName returns the name of a rule of a policy in the status of an Incident, such as gpu-nodes/default.
func RuleName(policy, rule string) string {
	return policy + "/" + rule
}

// ActionDNSName returns a recovery action in the form of a DNS name, for the names of the requests of its step.
func ActionDNSName(action string) string {
	return strings.ReplaceAll(strings.ToLower(action), "_", "-")
}

// TargetNodeNames returns the nodes that the ValidationRequest targets by name.
func (vr *ValidationRequest) TargetNodeNames() []string {
	var nodeNames []string

	for _, target := range vr.Spec.Targets {
		if target.Name != "" {
			nodeNames = append(nodeNames, target.Name)
		}
	}

	return nodeNames
}

// IncidentResolved reports whether each impact of each entry of spec is resolved.
func IncidentResolved(spec *IncidentSpec) bool {
	for i := range spec.Incidents {
		if EntryOpen(&spec.Incidents[i]) {
			return false
		}
	}

	return true
}

// EntryOpen reports whether an impact of entry is open: not resolved.
func EntryOpen(entry *IncidentEntry) bool {
	for i := range entry.Impact {
		if !entry.Impact[i].Resolved {
			return true
		}
	}

	return false
}

// EntityOf returns the entity of an impact for the selector of a device: its kind and its match, as kind/match.
func EntityOf(selector EntitySelector) string {
	return selector.Kind + "/" + selector.Match
}

// SelectorOf returns the selector of the entity of an impact, and false for an entity that is empty or not kind/match.
func SelectorOf(entity string) (EntitySelector, bool) {
	kind, match, found := strings.Cut(entity, "/")
	if !found || kind == "" || match == "" {
		return EntitySelector{}, false
	}

	return EntitySelector{Kind: kind, Match: match}, true
}

// ImpactEntity returns the entity of an impact of entry: its device in a device entry, else the selector of the entry.
func ImpactEntity(entry *IncidentEntry, impact *Impact) (EntitySelector, bool) {
	deviceEntry := entry.Type == IncidentTypeDeviceFailed || entry.Type == IncidentTypeDeviceDegraded
	if deviceEntry {
		return SelectorOf(impact.Entity)
	}

	if entry.Selector != nil {
		return *entry.Selector, true
	}

	return EntitySelector{}, false
}

// CopyType returns the type of the entry of the copies of an entry of entryType, or "" for a type with no copies.
func CopyType(entryType IncidentType) IncidentType {
	return copyTypes[entryType]
}

// CopyReopenCount returns the count of a copy of entity and reason in an entry of copyType: the sum of its sources.
func CopyReopenCount(spec *IncidentSpec, copyType IncidentType, entity, reason string) int32 {
	var count int32

	for i := range spec.Incidents {
		entry := &spec.Incidents[i]
		if CopyType(entry.Type) != copyType {
			continue
		}

		for j := range entry.Impact {
			source := &entry.Impact[j]
			if source.Entity == entity && source.Reason == reason {
				count += source.ReopenCount
			}
		}
	}

	return count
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
