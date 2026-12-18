package incidentreport

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage/names"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/validation"
)

// strategy is the strategy of a create of an IncidentReport, for
// rest.BeforeCreate. The apiserver refuses generateName, so it never uses the
// name generator: a create strategy must have one.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/registry/wardle/flunder/strategy.go: flunderStrategy
type strategy struct {
	runtime.ObjectTyper
	names.NameGenerator
}

var _ rest.RESTCreateStrategy = strategy{}

// NamespaceScoped implements rest.RESTCreateStrategy.
func (strategy) NamespaceScoped() bool {
	return false
}

// PrepareForCreate implements rest.RESTCreateStrategy. It removes the status:
// a report has no status, and a client must not set one. The decoder of the
// server already removes the fields of a status, because the type has none.
func (strategy) PrepareForCreate(_ context.Context, obj runtime.Object) {
	obj.(*apiserver.IncidentReport).Status = apiserver.IncidentReportStatus{}
}

// Validate implements rest.RESTCreateStrategy.
func (strategy) Validate(_ context.Context, obj runtime.Object) field.ErrorList {
	return validation.ValidateIncidentReport(obj.(*apiserver.IncidentReport))
}

// WarningsOnCreate implements rest.RESTCreateStrategy. The apiserver sends no
// warnings for a new report.
func (strategy) WarningsOnCreate(context.Context, runtime.Object) []string {
	return nil
}

// Canonicalize implements rest.RESTCreateStrategy. A report has no other
// form.
func (strategy) Canonicalize(runtime.Object) {}
