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

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/validation"
)

// strategy is the strategy of a create of an IncidentReport. The apiserver refuses generateName, so it never uses the
// name generator: a create strategy must have one. The generic registry also needs a delete strategy, which the API
// does not serve.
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

// PrepareForCreate implements rest.RESTCreateStrategy. It sets the creation
// time from the clock, so that the specs can set the time. A report has no
// status: the decoder of the server removes a status of a request, because the
// type has none.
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

// WarningsOnCreate implements rest.RESTCreateStrategy. The apiserver sends no
// warnings for a new report.
func (strategy) WarningsOnCreate(context.Context, runtime.Object) []string {
	return nil
}

// Canonicalize implements rest.RESTCreateStrategy. A report has no other
// form.
func (strategy) Canonicalize(runtime.Object) {}
