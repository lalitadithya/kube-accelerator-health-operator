package incident

import (
	"context"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage/names"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// strategy is the strategy of the resource incidents: the strategy of a custom resource with a status subresource.
// Kubernetes: staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/strategy.go: NewStrategy
type strategy struct {
	runtime.ObjectTyper
	names.NameGenerator
}

var (
	_ rest.RESTCreateStrategy  = strategy{}
	_ rest.RESTUpdateStrategy  = strategy{}
	_ rest.RESTDeleteStrategy  = strategy{}
	_ rest.ResetFieldsStrategy = strategy{}
)

// NamespaceScoped implements rest.RESTCreateStrategy. An Incident is cluster-scoped.
func (strategy) NamespaceScoped() bool {
	return false
}

// GetResetFields implements rest.ResetFieldsStrategy: a write of the resource does not own the status.
func (strategy) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	return map[fieldpath.APIVersion]*fieldpath.Set{
		fieldpath.APIVersion(v1alpha1.APIGroupVersion.String()): fieldpath.NewSet(fieldpath.MakePathOrDie("status")),
	}
}

// PrepareForCreate implements rest.RESTCreateStrategy. A create cannot set the status, and the generation starts at 1.
func (strategy) PrepareForCreate(_ context.Context, obj runtime.Object) {
	incident := obj.(*v1alpha1.Incident)
	incident.Status = v1alpha1.IncidentStatus{}
	incident.Generation = 1
}

// PrepareForUpdate implements rest.RESTUpdateStrategy: it keeps the status, and updates the generation.
func (strategy) PrepareForUpdate(_ context.Context, obj, old runtime.Object) {
	incident, previous := obj.(*v1alpha1.Incident), old.(*v1alpha1.Incident)
	previous.Status.DeepCopyInto(&incident.Status)

	if !apiequality.Semantic.DeepEqual(incident.Spec, previous.Spec) {
		incident.Generation = previous.Generation + 1
	}
}

// Validate implements rest.RESTCreateStrategy: the name of an Incident is a DNS subdomain, as for a custom resource.
func (strategy) Validate(_ context.Context, obj runtime.Object) field.ErrorList {
	return validation.ValidateObjectMetaAccessor(&obj.(*v1alpha1.Incident).ObjectMeta, false,
		validation.NameIsDNSSubdomain, field.NewPath("metadata"))
}

// WarningsOnCreate implements rest.RESTCreateStrategy.
func (strategy) WarningsOnCreate(context.Context, runtime.Object) []string {
	return nil
}

// Canonicalize implements rest.RESTCreateStrategy. An Incident has no other form.
func (strategy) Canonicalize(runtime.Object) {}

// AllowCreateOnUpdate implements rest.RESTUpdateStrategy: an update does not create an Incident, but an apply can.
func (strategy) AllowCreateOnUpdate(context.Context) bool {
	return false
}

// AllowUnconditionalUpdate implements rest.RESTUpdateStrategy: an update needs a resourceVersion.
func (strategy) AllowUnconditionalUpdate(context.Context) bool {
	return false
}

// ValidateUpdate implements rest.RESTUpdateStrategy: it checks only that a set nodeUID does not change.
func (strategy) ValidateUpdate(_ context.Context, obj, old runtime.Object) field.ErrorList {
	incident, previous := obj.(*v1alpha1.Incident), old.(*v1alpha1.Incident)
	if previous.Spec.NodeUID != "" && incident.Spec.NodeUID != previous.Spec.NodeUID {
		return field.ErrorList{field.Invalid(field.NewPath("spec"), incident.Spec, "nodeUID is immutable")}
	}

	return nil
}

// WarningsOnUpdate implements rest.RESTUpdateStrategy.
func (strategy) WarningsOnUpdate(context.Context, runtime.Object, runtime.Object) []string {
	return nil
}

// statusStrategy is the strategy of the subresource incidents/status, whose update changes only the status.
// Kubernetes: staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/status_strategy.go: statusStrategy
type statusStrategy struct {
	strategy
}

// GetResetFields implements rest.ResetFieldsStrategy: a write of the status does not own the metadata or the spec.
func (statusStrategy) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	return map[fieldpath.APIVersion]*fieldpath.Set{
		fieldpath.APIVersion(v1alpha1.APIGroupVersion.String()): fieldpath.NewSet(
			fieldpath.MakePathOrDie("metadata"), fieldpath.MakePathOrDie("spec")),
	}
}

// PrepareForUpdate implements rest.RESTUpdateStrategy: only the status and the managed fields change.
func (statusStrategy) PrepareForUpdate(_ context.Context, obj, old runtime.Object) {
	incident := obj.(*v1alpha1.Incident)
	status, managedFields := incident.Status, incident.ManagedFields

	old.(*v1alpha1.Incident).DeepCopyInto(incident)
	incident.Status, incident.ManagedFields = status, managedFields
}

// ValidateUpdate implements rest.RESTUpdateStrategy. The status keeps the spec, so the rule of the nodeUID holds.
func (statusStrategy) ValidateUpdate(context.Context, runtime.Object, runtime.Object) field.ErrorList {
	return nil
}
