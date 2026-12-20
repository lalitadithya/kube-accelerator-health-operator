package stage

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// incidentEntryOrder orders the failure types for IncidentEntryToReconcile: node group, node, device; Failed first.
var incidentEntryOrder = [...]v1alpha1.IncidentType{
	v1alpha1.IncidentTypeNodeGroupFailed, v1alpha1.IncidentTypeNodeGroupDegraded,
	v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded,
	v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded,
}

// IncidentEntryToReconcile returns the first True entry of spec in incidentEntryOrder alone, else each entry of spec.
func IncidentEntryToReconcile(spec *v1alpha1.IncidentSpec) []*v1alpha1.IncidentEntry {
	for _, incidentType := range incidentEntryOrder {
		for i := range spec.Incidents {
			if entry := &spec.Incidents[i]; entry.Type == incidentType && entry.Status == metav1.ConditionTrue {
				return []*v1alpha1.IncidentEntry{entry}
			}
		}
	}

	entries := make([]*v1alpha1.IncidentEntry, 0, len(spec.Incidents))
	for i := range spec.Incidents {
		entries = append(entries, &spec.Incidents[i])
	}

	return entries
}

// CaughtUp reports whether the condition conditionType of incident has the generation of incident.
func CaughtUp(incident *v1alpha1.Incident, conditionType string) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, conditionType)

	return condition != nil && condition.ObservedGeneration == incident.Generation
}

// Reports tells whether the condition conditionType of incident has one of reasons, at the generation of incident.
func Reports(incident *v1alpha1.Incident, conditionType string, reasons ...string) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, conditionType)

	return condition != nil && condition.ObservedGeneration == incident.Generation &&
		slices.Contains(reasons, condition.Reason)
}

// ConditionChanged reports whether a stage records condition: a new status, reason, message or generation.
func ConditionChanged(incident *v1alpha1.Incident, condition metav1.Condition) bool {
	if condition.Type == "" {
		return false
	}

	current := meta.FindStatusCondition(incident.Status.Conditions, condition.Type)

	return current == nil || current.Status != condition.Status || current.Reason != condition.Reason ||
		current.Message != condition.Message || current.ObservedGeneration != generationOf(incident, condition)
}

// generationOf returns the generation that Record writes for condition: its own, or with none that of incident.
func generationOf(incident *v1alpha1.Incident, condition metav1.Condition) int64 {
	if condition.ObservedGeneration != 0 {
		return condition.ObservedGeneration
	}

	return incident.Generation
}

// CurrentCondition returns the condition conditionType of incident, or a condition with no type when it has none.
func CurrentCondition(incident *v1alpha1.Incident, conditionType string) metav1.Condition {
	if condition := meta.FindStatusCondition(incident.Status.Conditions, conditionType); condition != nil {
		return *condition
	}

	return metav1.Condition{}
}

// OpenEntries returns the failures of spec that are not resolved: the entries with the status True or Unknown.
func OpenEntries(spec *v1alpha1.IncidentSpec) []v1alpha1.IncidentEntry {
	var open []v1alpha1.IncidentEntry

	for _, entry := range spec.Incidents {
		if entry.Status != metav1.ConditionFalse {
			open = append(open, entry)
		}
	}

	return open
}

// NeedsFullDrain reports whether a failure of entries has no device type, or has an impact that needs the whole node.
func NeedsFullDrain(entries []v1alpha1.IncidentEntry) bool {
	return slices.ContainsFunc(entries, func(entry v1alpha1.IncidentEntry) bool {
		return entry.Type != v1alpha1.IncidentTypeDeviceFailed && entry.Type != v1alpha1.IncidentTypeDeviceDegraded ||
			slices.ContainsFunc(entry.Impact, nodeImpact)
	})
}

// nodeImpact reports whether impact is on the node, or has a first recovery step with an action wider than a device.
// NVSentinel: fault-remediation/pkg/reconciler/drain_scope.go: drainCoversAction
func nodeImpact(impact v1alpha1.Impact) bool {
	if impact.Selector.Kind == v1alpha1.EntityKindNode {
		return true
	}

	if len(impact.RecoveryLadder) == 0 {
		return false
	}

	step := impact.RecoveryLadder[0]

	return step.Action != "" && step.Scope != v1alpha1.ScopeDevice
}

// DrainScope returns what a drain moves for entries: the pods of the whole node (full), or the pods of the devices.
// NVSentinel: commons/pkg/drain/drain.go: PartialDrainEntity
func DrainScope(entries []v1alpha1.IncidentEntry) (devices []v1alpha1.EntitySelector, full bool, err error) {
	if NeedsFullDrain(entries) {
		return nil, true, nil
	}

	var unnamed []string

	for _, entry := range entries {
		if len(entry.Impact) == 0 && entry.Status != metav1.ConditionFalse {
			unnamed = append(unnamed, string(entry.Type))
		}

		for _, impact := range entry.Impact {
			if !slices.Contains(devices, impact.Selector) {
				devices = append(devices, impact.Selector)
			}
		}
	}

	if len(unnamed) > 0 {
		return nil, false, fmt.Errorf("the open failure %s names no device, so a partial drain cannot find its pods",
			strings.Join(unnamed, ", "))
	}

	slices.SortFunc(devices, func(a, b v1alpha1.EntitySelector) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Match, b.Match))
	})

	return devices, false, nil
}
