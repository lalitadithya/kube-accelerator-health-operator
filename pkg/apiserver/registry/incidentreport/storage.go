// Package incidentreport serves the IncidentReports as the resource incidentreports of the API of the apiserver:
// create, get, list, and the table that kubectl prints. The generic registry of k8s.io/apiserver keeps them over a
// storage.Interface, which the RESTOptions select.
package incidentreport

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage/names"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Resource is the group and the resource of the IncidentReports.
var Resource = internalversion.IncidentReportsResource

// REST is the storage of the resource incidentreports. A report does not change after its create, so the resource has
// no update, no patch and no delete. It serves no watch either, and its storage needs none. Discovery thus lists the
// verbs create, get and list: the API server derives the verbs from the interfaces of REST. The resource is
// cluster-scoped, as an Incident is.
// metrics-server: pkg/api/node.go: nodeMetrics
type REST struct {
	// store is the generic registry of the reports. REST serves only some of its verbs.
	store *genericregistry.Store

	// clock gives the creation time of a report, and its age in the table.
	clock clock.PassiveClock
}

var (
	_ rest.Storage              = &REST{}
	_ rest.StorageWithReadiness = &REST{}
	_ rest.Scoper               = &REST{}
	_ rest.KindProvider         = &REST{}
	_ rest.SingularNameProvider = &REST{}
	_ rest.ShortNamesProvider   = &REST{}
	_ rest.Creater              = &REST{} //nolint:misspell // k8s.io/apiserver names the interface so.
	_ rest.Getter               = &REST{}
	_ rest.Lister               = &REST{}
	_ rest.TableConvertor       = &REST{}
)

// NewREST returns the storage of the reports. optsGetter gives the storage.Interface of the reports. The typer gives
// the kind of a report in the errors of a create.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/registry/wardle/flunder/etcd.go: NewREST
func NewREST(typer runtime.ObjectTyper, optsGetter generic.RESTOptionsGetter, c clock.PassiveClock) (*REST, error) {
	r := &REST{clock: c}
	s := strategy{ObjectTyper: typer, NameGenerator: names.SimpleNameGenerator, clock: c}

	r.store = &genericregistry.Store{
		NewFunc:                   func() runtime.Object { return &v1alpha1.IncidentReport{} },
		NewListFunc:               func() runtime.Object { return &v1alpha1.IncidentReportList{} },
		DefaultQualifiedResource:  Resource,
		SingularQualifiedResource: schema.GroupResource{Group: v1alpha1.APIGroupName, Resource: "incidentreport"},
		CreateStrategy:            s,
		DeleteStrategy:            s,
		TableConvertor:            r,
	}

	if err := r.store.CompleteWithOptions(&generic.StoreOptions{RESTOptions: optsGetter}); err != nil {
		return nil, fmt.Errorf("failed to complete the storage of the IncidentReports: %w", err)
	}

	return r, nil
}

// New implements rest.Storage.
func (r *REST) New() runtime.Object {
	return r.store.New()
}

// Destroy implements rest.Storage. It closes the storage.Interface of the reports.
func (r *REST) Destroy() {
	r.store.Destroy()
}

// ReadinessCheck implements rest.StorageWithReadiness: the readiness of the storage.Interface of the reports.
func (r *REST) ReadinessCheck() error {
	return r.store.ReadinessCheck()
}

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

// Create adds a report, and returns the stored report. The apiserver sets the name of the report to the hash of its
// spec. A request with no name gets the name, and a request with another name is Invalid.
//
// A report with the name of a stored report writes nothing. When the stored report has the same full hash, the new
// report is a heartbeat, and the error is AlreadyExists. When the full hashes differ, the names collide, and the error
// is Conflict. With the option dryRun, Create checks the report, but it writes nothing.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go: Store.create
func (r *REST) Create(ctx context.Context, obj runtime.Object, createValidation rest.ValidateObjectFunc,
	options *metav1.CreateOptions) (runtime.Object, error) {
	report, ok := obj.(*v1alpha1.IncidentReport)
	if !ok {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("not an IncidentReport: %T", obj))
	}

	// The name comes before the registry, so that the registry does not generate a name from a generateName.
	if err := setName(report); err != nil {
		return nil, err
	}

	created, err := r.store.Create(ctx, report, createValidation, options)
	if apierrors.IsAlreadyExists(err) {
		return nil, r.existsError(ctx, report, err)
	}

	if err != nil {
		return nil, err
	}

	return created, nil
}

// existsError returns the error of a create of report when a stored report has its name. The same full hash means
// that report is a heartbeat of the stored report: the error stays AlreadyExists. Another full hash means that the
// names of two reports collide: the error is Conflict, and the store keeps the stored report. The name never gets
// longer, because then the name of a report would depend on the order of the writes.
func (r *REST) existsError(ctx context.Context, report *v1alpha1.IncidentReport, alreadyExists error) error {
	obj, err := r.store.Get(ctx, report.Name, &metav1.GetOptions{})
	if err != nil {
		return alreadyExists
	}

	stored, ok := obj.(*v1alpha1.IncidentReport)
	if !ok {
		return alreadyExists
	}

	storedHash, hash := stored.Annotations[v1alpha1.HashAnnotation], report.Annotations[v1alpha1.HashAnnotation]
	if storedHash == hash {
		return alreadyExists
	}

	return apierrors.NewConflict(Resource, report.Name, fmt.Errorf(
		"the name collides with the name of a stored report: the stored report has the hash %s, and this report "+
			"has the hash %s", storedHash, hash))
}

// setName sets the annotation of the hash of the spec of report, and its
// name, when the report has none. It replaces the annotation of the request.
// The validation of the strategy compares a name that the request sets with
// the hash.
func setName(report *v1alpha1.IncidentReport) error {
	// Only a measurement that is not JSON makes the hash fail. The decoder of
	// the server refuses such a value, so only a caller in Go can send one.
	hash, err := v1alpha1.Hash(&report.Spec)
	if err != nil {
		return apierrors.NewBadRequest(fmt.Sprintf("failed to hash the spec of the report: %v", err))
	}

	metav1.SetMetaDataAnnotation(&report.ObjectMeta, v1alpha1.HashAnnotation, hash)

	if report.Name == "" {
		report.Name = hash[:v1alpha1.NameLength]
	}

	return nil
}

// Get implements rest.Getter.
func (r *REST) Get(ctx context.Context, name string, opts *metav1.GetOptions) (runtime.Object, error) {
	return r.store.Get(ctx, name, opts)
}

// NewList implements rest.Lister.
func (r *REST) NewList() runtime.Object {
	return r.store.NewList()
}

// List implements rest.Lister. A list has pages with a limit and a continue token: each page reads the revision of
// the first page. The storage creates only, so it reads each earlier revision exactly.
func (r *REST) List(ctx context.Context, opts *metainternalversion.ListOptions) (runtime.Object, error) {
	return r.store.List(ctx, opts)
}
