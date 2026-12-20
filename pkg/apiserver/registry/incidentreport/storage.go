package incidentreport

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/uuid"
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

// REST is the storage of the resource incidentreports: a cluster-scoped resource with the verbs create, get and list.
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

// NewREST returns the storage of the reports, with the storage.Interface of optsGetter and the clock c.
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

// ShortNames implements rest.ShortNamesProvider: the short name ir.
func (r *REST) ShortNames() []string {
	return []string{"ir"}
}

// Create stores a new report, and gives a new UUID name to a report with no name.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go: Store.create
func (r *REST) Create(ctx context.Context, obj runtime.Object, createValidation rest.ValidateObjectFunc,
	options *metav1.CreateOptions) (runtime.Object, error) {
	report, ok := obj.(*v1alpha1.IncidentReport)
	if !ok {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("not an IncidentReport: %T", obj))
	}

	if report.Name == "" {
		report.Name = string(uuid.NewUUID())
	}

	return r.store.Create(ctx, report, createValidation, options)
}

// Get implements rest.Getter.
func (r *REST) Get(ctx context.Context, name string, opts *metav1.GetOptions) (runtime.Object, error) {
	return r.store.Get(ctx, name, opts)
}

// NewList implements rest.Lister.
func (r *REST) NewList() runtime.Object {
	return r.store.NewList()
}

// List implements rest.Lister, with pages of a limit and a continue token.
func (r *REST) List(ctx context.Context, opts *metainternalversion.ListOptions) (runtime.Object, error) {
	return r.store.List(ctx, opts)
}
