// Package incidentreport serves the IncidentReports of a store as the
// resource incidentreports of the API of the apiserver: create, get, list, and
// the table that kubectl prints.
package incidentreport

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage/names"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/store"
)

// REST is the storage of the resource incidentreports. It adds reports to a
// store, and reads them. A report does not change after its create, so the
// resource has no update, no patch and no delete. It serves no watch either,
// so discovery lists the verbs create, get and list. The resource is
// cluster-scoped, as an Incident is.
// metrics-server: pkg/api/node.go: nodeMetrics
type REST struct {
	store store.Store

	// strategy prepares and checks a new report.
	strategy strategy

	// clock gives the creation time of a report, and its age in the table.
	clock clock.PassiveClock
}

var (
	_ rest.Storage              = &REST{}
	_ rest.Scoper               = &REST{}
	_ rest.KindProvider         = &REST{}
	_ rest.SingularNameProvider = &REST{}
	_ rest.ShortNamesProvider   = &REST{}
	_ rest.Creater              = &REST{} //nolint:misspell // k8s.io/apiserver names the interface so.
	_ rest.Getter               = &REST{}
	_ rest.Lister               = &REST{}
	_ rest.TableConvertor       = &REST{}
)

// NewREST returns the storage of the reports of s. The typer gives the kind of
// a report in the errors of a create.
func NewREST(s store.Store, typer runtime.ObjectTyper, c clock.PassiveClock) *REST {
	return &REST{
		store:    s,
		strategy: strategy{ObjectTyper: typer, NameGenerator: names.SimpleNameGenerator},
		clock:    c,
	}
}

// New implements rest.Storage.
func (r *REST) New() runtime.Object {
	return &apiserver.IncidentReport{}
}

// Destroy implements rest.Storage. The store needs no cleanup.
func (r *REST) Destroy() {}

// NamespaceScoped implements rest.Scoper.
func (r *REST) NamespaceScoped() bool {
	return false
}

// Kind implements rest.KindProvider.
func (r *REST) Kind() string {
	return "IncidentReport"
}

// GetSingularName implements rest.SingularNameProvider.
func (r *REST) GetSingularName() string {
	return "incidentreport"
}

// ShortNames implements rest.ShortNamesProvider. No built-in resource of
// Kubernetes 1.37 and no CRD of this repository has the short name ir.
func (r *REST) ShortNames() []string {
	return []string{"ir"}
}

// Create adds a report to the store, and returns the stored report: the create
// of the API. The apiserver sets the name of the report to the hash of its spec,
// and the creation time, the UID and the resourceVersion. A request with no
// name gets the name. A request with another name is Invalid.
//
// A report with the name of a stored report writes nothing. When the stored
// report has the same full hash, the new report is a heartbeat, and the error
// is AlreadyExists. When the full hashes differ, the names collide, and the
// error is Conflict. With the option dryRun, Create checks the report, but it
// writes nothing.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go: Store.create
func (r *REST) Create(ctx context.Context, obj runtime.Object, createValidation rest.ValidateObjectFunc,
	options *metav1.CreateOptions) (runtime.Object, error) {
	report, ok := obj.(*apiserver.IncidentReport)
	if !ok {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("not an IncidentReport: %T", obj))
	}

	// The handler of the server removes the creation time and the UID of the
	// request, and the store sets the resourceVersion.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/rest/meta.go: FillObjectMetaSystemFields
	report.CreationTimestamp = metav1.NewTime(r.clock.Now())
	report.UID = uuid.NewUUID()

	// The name comes before the checks, as a generated name does.
	if err := setName(report); err != nil {
		return nil, err
	}

	if err := rest.BeforeCreate(r.strategy, ctx, report); err != nil {
		return nil, err
	}

	if createValidation != nil {
		if err := createValidation(ctx, report.DeepCopyObject()); err != nil {
			return nil, err
		}
	}

	created, err := r.store.Create(ctx, report, options)
	if err != nil {
		return nil, err
	}

	return created, nil
}

// setName sets the annotation of the hash of the spec of report, and its
// name, when the report has none. It replaces the annotation of the request.
// The validation of the strategy compares a name that the request sets with
// the hash.
func setName(report *apiserver.IncidentReport) error {
	spec := &v1alpha1.IncidentReportSpec{}
	if err := v1alpha1.Convert_apiserver_IncidentReportSpec_To_v1alpha1_IncidentReportSpec(&report.Spec, spec,
		nil); err != nil {
		return apierrors.NewInternalError(err)
	}

	// Only a measurement that is not JSON makes the hash fail. The decoder of
	// the server refuses such a value, so only a caller in Go can send one.
	hash, err := v1alpha1.Hash(spec)
	if err != nil {
		return apierrors.NewBadRequest(fmt.Sprintf("failed to hash the spec of the report: %v", err))
	}

	metav1.SetMetaDataAnnotation(&report.ObjectMeta, v1alpha1.HashAnnotation, hash)

	if report.Name == "" {
		report.Name = hash[:v1alpha1.NameLength]
	}

	return nil
}

// Get implements rest.Getter. It returns no object with an error, so that
// the result is never a nil report in a non-nil interface.
func (r *REST) Get(ctx context.Context, name string, opts *metav1.GetOptions) (runtime.Object, error) {
	report, err := r.store.Get(ctx, name, opts)
	if err != nil {
		return nil, err
	}

	return report, nil
}

// NewList implements rest.Lister.
func (r *REST) NewList() runtime.Object {
	return &apiserver.IncidentReportList{}
}

// List implements rest.Lister.
func (r *REST) List(ctx context.Context, opts *metainternalversion.ListOptions) (runtime.Object, error) {
	list, err := r.store.List(ctx, opts)
	if err != nil {
		return nil, err
	}

	return list, nil
}
