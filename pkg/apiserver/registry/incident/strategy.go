package incident

import (
	"context"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	authuser "k8s.io/apiserver/pkg/authentication/user"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage/names"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// strategy is the strategy of the resource incidents: the strategy of a custom resource with a status subresource.
// Kubernetes: staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/strategy.go: NewStrategy
type strategy struct {
	runtime.ObjectTyper
	names.NameGenerator

	// incidentController is the agent of the incident controller as namespace/name, or empty with none.
	incidentController string

	// username is the username of the service account of the incident controller, or empty with none.
	username string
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
		fieldpath.APIVersion(incidentv1alpha1.APIGroupVersion.String()): fieldpath.NewSet(fieldpath.MakePathOrDie("status")),
	}
}

// PrepareForCreate implements rest.RESTCreateStrategy. A create cannot set the status, and the generation starts at 1.
func (strategy) PrepareForCreate(_ context.Context, obj runtime.Object) {
	incident := obj.(*incidentv1alpha1.Incident)
	incident.Status = incidentv1alpha1.IncidentStatus{}
	incident.Generation = 1
}

// PrepareForUpdate implements rest.RESTUpdateStrategy: it keeps the status, and updates the generation.
func (strategy) PrepareForUpdate(_ context.Context, obj, old runtime.Object) {
	incident := obj.(*incidentv1alpha1.Incident)
	previous := old.(*incidentv1alpha1.Incident)
	previous.Status.DeepCopyInto(&incident.Status)

	if !apiequality.Semantic.DeepEqual(incident.Spec, previous.Spec) {
		incident.Generation = previous.Generation + 1
	}
}

// Validate implements rest.RESTCreateStrategy: the name is a DNS subdomain, and the check of the spec passes.
func (s strategy) Validate(ctx context.Context, obj runtime.Object) field.ErrorList {
	incident := obj.(*incidentv1alpha1.Incident)
	allErrs := validation.ValidateObjectMetaAccessor(
		&incident.ObjectMeta,
		false,
		validation.NameIsDNSSubdomain,
		field.NewPath("metadata"),
	)
	specErrs := incidentvalidation.ValidateIncidentSpec(&incident.Spec, nil, s.writerOf(ctx), s.incidentController)

	return append(allErrs, specErrs...)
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

// ValidateUpdate implements rest.RESTUpdateStrategy: it runs the check of the spec for the writer of the request.
func (s strategy) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	incident := obj.(*incidentv1alpha1.Incident)
	previous := old.(*incidentv1alpha1.Incident)

	return incidentvalidation.ValidateIncidentSpec(&incident.Spec, &previous.Spec, s.writerOf(ctx), s.incidentController)
}

// writerOf returns the writer of the request: the API server, the incident controller, or a user for each other one.
func (s strategy) writerOf(ctx context.Context) incidentvalidation.Writer {
	requester, ok := genericapirequest.UserFrom(ctx)

	switch {
	case ok && requester.GetName() == authuser.APIServerUser:
		return incidentvalidation.APIServer
	case ok && s.username != "" && requester.GetName() == s.username:
		return incidentvalidation.IncidentController
	default:
		return incidentvalidation.User
	}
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
