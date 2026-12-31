package incident

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// statusStrategy is the strategy of the subresource incidents/status, whose update changes only the status.
// Kubernetes: staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/status_strategy.go: statusStrategy
type statusStrategy struct {
	strategy
}

// GetResetFields implements rest.ResetFieldsStrategy: a write of the status does not own the metadata or the spec.
func (statusStrategy) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	return map[fieldpath.APIVersion]*fieldpath.Set{
		fieldpath.APIVersion(incidentv1alpha1.APIGroupVersion.String()): fieldpath.NewSet(
			fieldpath.MakePathOrDie("metadata"),
			fieldpath.MakePathOrDie("spec"),
		),
	}
}

// PrepareForUpdate implements rest.RESTUpdateStrategy: only the status and the managed fields change.
func (statusStrategy) PrepareForUpdate(_ context.Context, obj, old runtime.Object) {
	incident := obj.(*incidentv1alpha1.Incident)
	status := incident.Status
	managedFields := incident.ManagedFields

	old.(*incidentv1alpha1.Incident).DeepCopyInto(incident)
	incident.Status = status
	incident.ManagedFields = managedFields
}

// ValidateUpdate implements rest.RESTUpdateStrategy. The status keeps the spec, so the check of the spec holds.
func (statusStrategy) ValidateUpdate(context.Context, runtime.Object, runtime.Object) field.ErrorList {
	return nil
}
