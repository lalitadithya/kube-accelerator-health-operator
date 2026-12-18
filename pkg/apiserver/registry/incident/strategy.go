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

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	pipelinev1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// strategy is the strategy of the resource incidents: the strategy of a custom resource with a status subresource,
// for the Go type of the Incident. A write of the resource keeps the status, and a change of the spec increments the
// generation. The generic registry increments the generation at the first deletion of an Incident with finalizers.
// Each method ports the method of the same name of customResourceStrategy, unless its comment tells otherwise.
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
		fieldpath.APIVersion(v1alpha1.SchemeGroupVersion.String()): fieldpath.NewSet(fieldpath.MakePathOrDie("status")),
	}
}

// PrepareForCreate implements rest.RESTCreateStrategy. A create cannot set the status, and the generation starts at 1.
func (strategy) PrepareForCreate(_ context.Context, obj runtime.Object) {
	incident := obj.(*pipelinev1alpha1.Incident)
	incident.Status = pipelinev1alpha1.IncidentStatus{}
	incident.Generation = 1
}

// PrepareForUpdate implements rest.RESTUpdateStrategy. An update keeps the status, and a change of the spec
// increments the generation.
func (strategy) PrepareForUpdate(_ context.Context, obj, old runtime.Object) {
	incident, previous := obj.(*pipelinev1alpha1.Incident), old.(*pipelinev1alpha1.Incident)
	previous.Status.DeepCopyInto(&incident.Status)

	if !apiequality.Semantic.DeepEqual(incident.Spec, previous.Spec) {
		incident.Generation = previous.Generation + 1
	}
}

// Validate implements rest.RESTCreateStrategy. The name of an Incident is a DNS subdomain, as the name of a custom
// resource. The generic registry checks the other metadata. The apiserver does not check the OpenAPI schema of the CRD
// yet.
func (strategy) Validate(_ context.Context, obj runtime.Object) field.ErrorList {
	return validation.ValidateObjectMetaAccessor(&obj.(*pipelinev1alpha1.Incident).ObjectMeta, false,
		validation.NameIsDNSSubdomain, field.NewPath("metadata"))
}

// WarningsOnCreate implements rest.RESTCreateStrategy.
func (strategy) WarningsOnCreate(context.Context, runtime.Object) []string {
	return nil
}

// Canonicalize implements rest.RESTCreateStrategy. An Incident has no other form.
func (strategy) Canonicalize(runtime.Object) {}

// AllowCreateOnUpdate implements rest.RESTUpdateStrategy. An update does not create an Incident, as for a custom
// resource. A server-side apply can create one.
func (strategy) AllowCreateOnUpdate(context.Context) bool {
	return false
}

// AllowUnconditionalUpdate implements rest.RESTUpdateStrategy. An update needs a resourceVersion, as for a custom
// resource.
func (strategy) AllowUnconditionalUpdate(context.Context) bool {
	return false
}

// ValidateUpdate implements rest.RESTUpdateStrategy. It checks only the rule of the CRD that the nodeUID does not
// change, with the message of the rule.
func (strategy) ValidateUpdate(_ context.Context, obj, old runtime.Object) field.ErrorList {
	incident, previous := obj.(*pipelinev1alpha1.Incident), old.(*pipelinev1alpha1.Incident)
	if previous.Spec.NodeUID != "" && incident.Spec.NodeUID != previous.Spec.NodeUID {
		return field.ErrorList{field.Invalid(field.NewPath("spec"), incident.Spec, "nodeUID is immutable")}
	}

	return nil
}

// WarningsOnUpdate implements rest.RESTUpdateStrategy.
func (strategy) WarningsOnUpdate(context.Context, runtime.Object, runtime.Object) []string {
	return nil
}

// statusStrategy is the strategy of the subresource incidents/status. An update of it changes only the status. Each
// method ports the method of the same name of statusStrategy, unless its comment tells otherwise.
// Kubernetes: staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/status_strategy.go: statusStrategy
type statusStrategy struct {
	strategy
}

// GetResetFields implements rest.ResetFieldsStrategy: a write of the status does not own the metadata or the spec.
func (statusStrategy) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	return map[fieldpath.APIVersion]*fieldpath.Set{
		fieldpath.APIVersion(v1alpha1.SchemeGroupVersion.String()): fieldpath.NewSet(
			fieldpath.MakePathOrDie("metadata"), fieldpath.MakePathOrDie("spec")),
	}
}

// PrepareForUpdate implements rest.RESTUpdateStrategy. The update keeps the stored Incident, with the new status and
// the new managed fields.
func (statusStrategy) PrepareForUpdate(_ context.Context, obj, old runtime.Object) {
	incident := obj.(*pipelinev1alpha1.Incident)
	status, managedFields := incident.Status, incident.ManagedFields

	old.(*pipelinev1alpha1.Incident).DeepCopyInto(incident)
	incident.Status, incident.ManagedFields = status, managedFields
}

// ValidateUpdate implements rest.RESTUpdateStrategy. The status keeps the spec, so the rule of the nodeUID holds.
func (statusStrategy) ValidateUpdate(context.Context, runtime.Object, runtime.Object) field.ErrorList {
	return nil
}
