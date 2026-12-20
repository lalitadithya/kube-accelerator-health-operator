package incidentreport

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage/names"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// strategy is the create strategy of the IncidentReports, and the delete strategy that the generic registry needs.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/registry/wardle/flunder/strategy.go: flunderStrategy
type strategy struct {
	runtime.ObjectTyper
	names.NameGenerator

	// clock gives the creation time of a report.
	clock clock.PassiveClock
}

var (
	_ rest.RESTCreateStrategy = strategy{}
	_ rest.RESTDeleteStrategy = strategy{}
)

// NamespaceScoped implements rest.RESTCreateStrategy.
func (strategy) NamespaceScoped() bool {
	return false
}

// PrepareForCreate implements rest.RESTCreateStrategy: it sets the creation time from the clock.
func (s strategy) PrepareForCreate(_ context.Context, obj runtime.Object) {
	report, ok := obj.(*v1alpha1.IncidentReport)
	if !ok {
		return
	}

	report.CreationTimestamp = metav1.NewTime(s.clock.Now())
}

// Validate implements rest.RESTCreateStrategy.
func (strategy) Validate(_ context.Context, obj runtime.Object) field.ErrorList {
	report, ok := obj.(*v1alpha1.IncidentReport)
	if !ok {
		return field.ErrorList{field.InternalError(nil, fmt.Errorf("not an IncidentReport: %T", obj))}
	}

	return validation.ValidateIncidentReport(report)
}

// WarningsOnCreate implements rest.RESTCreateStrategy: a new report gets no warnings.
func (strategy) WarningsOnCreate(context.Context, runtime.Object) []string {
	return nil
}

// Canonicalize implements rest.RESTCreateStrategy: a report has no other form.
func (strategy) Canonicalize(runtime.Object) {}
