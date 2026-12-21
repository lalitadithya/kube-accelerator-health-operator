package stage

import (
	"cmp"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// incidentEntryOrder is the precedence order of the failure types: node group, node, device; Failed first.
var incidentEntryOrder = [...]v1alpha1.IncidentType{
	v1alpha1.IncidentTypeNodeGroupFailed, v1alpha1.IncidentTypeNodeGroupDegraded,
	v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded,
	v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded,
}

// SelectedEntry returns the first entry of spec with an open impact in the precedence order, or nil for a release.
func SelectedEntry(spec *v1alpha1.IncidentSpec) *v1alpha1.IncidentEntry {
	for _, incidentType := range incidentEntryOrder {
		for i := range spec.Incidents {
			if entry := &spec.Incidents[i]; entry.Type == incidentType && v1alpha1.EntryOpen(entry) {
				return entry
			}
		}
	}

	return nil
}

// TypeRank returns the place of a type in the precedence order, highest for NodeGroupFailed, and 0 for no type.
func TypeRank(incidentType v1alpha1.IncidentType) int {
	index := slices.Index(incidentEntryOrder[:], incidentType)
	if index < 0 {
		return 0
	}

	return len(incidentEntryOrder) - index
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

// DrainScope returns the devices that a drain of failure moves the pods of, or nil for the pods of the whole node.
// NVSentinel: commons/pkg/drain/drain.go: PartialDrainEntity
func DrainScope(failure *v1alpha1.IncidentEntry) ([]v1alpha1.EntitySelector, error) {
	if failure.Type != v1alpha1.IncidentTypeDeviceFailed && failure.Type != v1alpha1.IncidentTypeDeviceDegraded {
		return nil, nil
	}

	var devices []v1alpha1.EntitySelector

	for _, impact := range failure.Impact {
		device, ok := v1alpha1.SelectorOf(impact.Entity)
		if !ok {
			return nil, fmt.Errorf("the failure %s has an impact with no device, so a partial drain cannot find its "+
				"pods", failure.Type)
		}

		if !slices.Contains(devices, device) {
			devices = append(devices, device)
		}
	}

	slices.SortFunc(devices, func(a, b v1alpha1.EntitySelector) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Match, b.Match))
	})

	return devices, nil
}
