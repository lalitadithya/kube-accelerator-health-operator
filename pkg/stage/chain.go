package stage

import (
	"cmp"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// incidentEntryOrder is the precedence order of the entry types: node group, node, device; Failed first.
var incidentEntryOrder = [...]incidentv1alpha1.IncidentType{
	incidentv1alpha1.IncidentTypeNodeGroupFailed,
	incidentv1alpha1.IncidentTypeNodeGroupDegraded,
	incidentv1alpha1.IncidentTypeNodeFailed,
	incidentv1alpha1.IncidentTypeNodeDegraded,
	incidentv1alpha1.IncidentTypeDeviceFailed,
	incidentv1alpha1.IncidentTypeDeviceDegraded,
}

// SelectedEntry returns the first entry of spec with an open impact in the precedence order, or nil for a release.
func SelectedEntry(spec *incidentv1alpha1.IncidentSpec) *incidentv1alpha1.IncidentEntry {
	for _, entryType := range incidentEntryOrder {
		for i := range spec.Incidents {
			if entry := &spec.Incidents[i]; entry.Type == entryType && incidentv1alpha1.EntryOpen(entry) {
				return entry
			}
		}
	}

	return nil
}

// EntryRevision returns the revision of a plan of entry: the sum of the revisions of its impacts.
func EntryRevision(entry *incidentv1alpha1.IncidentEntry) int32 {
	var revision int32

	for _, impact := range entry.Impact {
		revision += impact.Revision
	}

	return revision
}

// TypeRank returns the place of a type in the precedence order, highest for NodeGroupFailed, and 0 for no type.
func TypeRank(entryType incidentv1alpha1.IncidentType) int {
	index := slices.Index(incidentEntryOrder[:], entryType)
	if index < 0 {
		return 0
	}

	return len(incidentEntryOrder) - index
}

// Reports tells whether the condition conditionType of incident has one of reasons, at the generation of incident.
func Reports(incident *incidentv1alpha1.Incident, conditionType string, reasons ...string) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, conditionType)

	return condition != nil && condition.ObservedGeneration == incident.Generation &&
		slices.Contains(reasons, condition.Reason)
}

// ConditionChanged reports whether a stage records condition: a new status, reason, message or generation.
func ConditionChanged(incident *incidentv1alpha1.Incident, condition metav1.Condition) bool {
	if condition.Type == "" {
		return false
	}

	current := meta.FindStatusCondition(incident.Status.Conditions, condition.Type)

	return current == nil || current.Status != condition.Status || current.Reason != condition.Reason ||
		current.Message != condition.Message || current.ObservedGeneration != condition.ObservedGeneration
}

// PlanGeneration returns the generation of the stored plan of a stage: that of its condition conditionType, or 0.
func PlanGeneration(incident *incidentv1alpha1.Incident, conditionType string) int64 {
	if condition := meta.FindStatusCondition(incident.Status.Conditions, conditionType); condition != nil {
		return condition.ObservedGeneration
	}

	return 0
}

// PlansAgain reports whether a stage plans again: with no plan stored, or with its condition at another generation.
func PlansAgain(incident *incidentv1alpha1.Incident, conditionType string, planStored bool) bool {
	return !planStored || PlanGeneration(incident, conditionType) != incident.Generation
}

// ErrorCondition returns the stored condition of the type of condition with its message, or condition with none stored.
func ErrorCondition(incident *incidentv1alpha1.Incident, condition metav1.Condition) metav1.Condition {
	stored := meta.FindStatusCondition(incident.Status.Conditions, condition.Type)
	if stored == nil {
		return condition
	}

	failed := *stored
	failed.Message = condition.Message

	return failed
}

// DrainScope returns the devices that a drain of entry moves the pods of, or nil for the pods of the whole node.
// NVSentinel: commons/pkg/drain/drain.go: PartialDrainEntity
func DrainScope(entry *incidentv1alpha1.IncidentEntry) []incidentv1alpha1.EntitySelector {
	deviceEntry := entry.Type == incidentv1alpha1.IncidentTypeDeviceFailed ||
		entry.Type == incidentv1alpha1.IncidentTypeDeviceDegraded
	if !deviceEntry {
		return nil
	}

	var devices []incidentv1alpha1.EntitySelector

	for _, impact := range entry.Impact {
		if device, _ := incidentv1alpha1.SelectorOf(impact.Entity); !slices.Contains(devices, device) {
			devices = append(devices, device)
		}
	}

	slices.SortFunc(devices, func(device, otherDevice incidentv1alpha1.EntitySelector) int {
		return cmp.Or(cmp.Compare(device.Kind, otherDevice.Kind), cmp.Compare(device.Match, otherDevice.Match))
	})

	return devices
}
