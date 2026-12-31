package v1alpha1

import (
	"fmt"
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
func StageCondition(incident *Incident, conditionType, reason, message string) metav1.Condition {
	conditions := slices.Clone(incident.Status.Conditions)

	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               conditionType,
		Status:             StageStatus(reason),
		ObservedGeneration: incident.Generation,
		Reason:             reason,
		Message:            message,
	})

	return *meta.FindStatusCondition(conditions, conditionType)
}

// StageStatus returns the status of the condition of a stage with reason: True for ReasonSucceeded, else False.
func StageStatus(reason string) metav1.ConditionStatus {
	if reason == ReasonSucceeded {
		return metav1.ConditionTrue
	}

	return metav1.ConditionFalse
}

// DNSName returns value as a lowercase DNS name for a Kubernetes object, with a dash for each underscore.
func DNSName(value string) string {
	return strings.ReplaceAll(strings.ToLower(value), "_", "-")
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

// CopyRevision returns the revision of a copy of entity and reason in an entry of copyType: 1, plus each source reopen.
func CopyRevision(spec *IncidentSpec, copyType IncidentType, entity, reason string) int32 {
	revision := int32(1)

	for i := range spec.Incidents {
		entry := &spec.Incidents[i]
		if CopyType(entry.Type) != copyType {
			continue
		}

		for j := range entry.Impact {
			source := &entry.Impact[j]
			if source.Entity == entity && source.Reason == reason {
				revision += source.Revision - 1
			}
		}
	}

	return revision
}

// ConditionReason returns the reason of the condition conditionType, such as InProgress, or "" with no condition.
func ConditionReason(conditions []metav1.Condition, conditionType string) string {
	if condition := meta.FindStatusCondition(conditions, conditionType); condition != nil {
		return condition.Reason
	}

	return ""
}

// laterStages are the conditions of the stages after the quarantine, the latest stage first.
var laterStages = []string{
	ConditionRemediated,
	ConditionLogCollected,
	ConditionDrained,
}

// stageStates are the states of the reasons that each stage of laterStages writes.
var stageStates = map[string]map[string]NodeState{
	ConditionRemediated: {
		ReasonInProgress: NodeStateRemediating,
		ReasonSucceeded:  NodeStateRemediationSucceeded,
		ReasonFailed:     NodeStateRemediationFailed,
	},
	ConditionLogCollected: {
		ReasonInProgress: NodeStateLogCollecting,
		ReasonSucceeded:  NodeStateLogCollectionSucceeded,
	},
	ConditionDrained: {
		ReasonInProgress: NodeStateDraining,
		ReasonSucceeded:  NodeStateDrainSucceeded,
		ReasonFailed:     NodeStateDrainFailed,
	},
}

// NodeStateOf returns the state of the pipeline of incident from its stage conditions, or "" with no quarantine.
func NodeStateOf(incident *Incident) (NodeState, error) {
	conditions := incident.Status.Conditions

	quarantined := meta.FindStatusCondition(conditions, ConditionQuarantined)
	if quarantined == nil || quarantined.Status != metav1.ConditionTrue {
		return "", nil
	}

	for _, conditionType := range laterStages {
		condition := meta.FindStatusCondition(conditions, conditionType)

		atQuarantineGeneration := condition != nil && condition.ObservedGeneration == quarantined.ObservedGeneration
		if !atQuarantineGeneration {
			continue
		}

		state, ok := stageStates[conditionType][condition.Reason]
		if !ok {
			return "", fmt.Errorf(
				"the condition %s of node %s has the reason %s, which has no state",
				conditionType,
				incident.Spec.NodeMeta.Name,
				condition.Reason,
			)
		}

		return state, nil
	}

	return NodeStateQuarantined, nil
}
