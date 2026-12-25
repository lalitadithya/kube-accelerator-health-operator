package stage

import (
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// InputsChanged passes each event but an Incident update with a new version in which inputsDiffer finds no change.
func InputsChanged(inputsDiffer func(oldIncident, newIncident *incidentv1alpha1.Incident) bool) predicate.Funcs {
	return predicate.Funcs{
		UpdateFunc: func(update event.UpdateEvent) bool {
			oldIncident, oldIsIncident := update.ObjectOld.(*incidentv1alpha1.Incident)
			newIncident, newIsIncident := update.ObjectNew.(*incidentv1alpha1.Incident)

			resync := update.ObjectOld.GetResourceVersion() == update.ObjectNew.GetResourceVersion()

			return !oldIsIncident || !newIsIncident || resync || inputsDiffer(oldIncident, newIncident)
		},
	}
}

// GenerationOrDeleteDiffers reports whether two versions of an Incident differ in the generation or the delete.
func GenerationOrDeleteDiffers(oldIncident, newIncident *incidentv1alpha1.Incident) bool {
	return oldIncident.Generation != newIncident.Generation ||
		!oldIncident.DeletionTimestamp.Equal(newIncident.DeletionTimestamp)
}

// ConditionsDiffer reports whether two versions of an Incident differ in a condition of conditionTypes.
func ConditionsDiffer(oldIncident, newIncident *incidentv1alpha1.Incident, conditionTypes ...string) bool {
	for _, conditionType := range conditionTypes {
		oldCondition := meta.FindStatusCondition(oldIncident.Status.Conditions, conditionType)
		newCondition := meta.FindStatusCondition(newIncident.Status.Conditions, conditionType)

		conditionChanged := !apiequality.Semantic.DeepEqual(oldCondition, newCondition)
		if conditionChanged {
			return true
		}
	}

	return false
}
