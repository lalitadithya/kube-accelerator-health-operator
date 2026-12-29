package incidentreport

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/names"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Resource is the group and the resource of the IncidentReports.
var Resource = internalversion.IncidentReportsResource

// DefaultMaxWatches is the default of the most watches of the reports that a replica serves at one time.
const DefaultMaxWatches = 10

// MaxListLimit is the largest page of a list of the reports, and the most reports of a list with no limit.
const MaxListLimit = 1000

// retryAfterSeconds is the Retry-After of a watch over the limit, in seconds.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/filters/maxinflight.go: retryAfter
const retryAfterSeconds = 1

// REST is the storage of the resource incidentreports: cluster-scoped, with the verbs create, get, list and watch.
// metrics-server: pkg/api/node.go: nodeMetrics
type REST struct {
	// store is the generic registry of the reports. REST serves only some of its verbs.
	store *genericregistry.Store

	// clock gives the creation time of a report, and its age in the table.
	clock clock.PassiveClock

	// watches holds one slot for each watch that the replica serves, up to the limit of the watches.
	watches chan struct{}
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
	_ rest.Watcher              = &REST{}
	_ rest.TableConvertor       = &REST{}
)

// NewREST returns the storage of the reports over optsGetter, with reportClock, and at most maxWatches watches.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/registry/wardle/flunder/etcd.go: NewREST
func NewREST(
	typer runtime.ObjectTyper,
	optsGetter generic.RESTOptionsGetter,
	reportClock clock.PassiveClock,
	maxWatches int,
) (*REST, error) {
	storage := &REST{
		clock:   reportClock,
		watches: make(chan struct{}, maxWatches),
	}
	reportStrategy := strategy{
		ObjectTyper:   typer,
		NameGenerator: names.SimpleNameGenerator,
		clock:         reportClock,
	}

	storage.store = &genericregistry.Store{
		NewFunc:                   func() runtime.Object { return &incidentv1alpha1.IncidentReport{} },
		NewListFunc:               func() runtime.Object { return &incidentv1alpha1.IncidentReportList{} },
		DefaultQualifiedResource:  Resource,
		SingularQualifiedResource: schema.GroupResource{Group: incidentv1alpha1.APIGroupName, Resource: "incidentreport"},
		CreateStrategy:            reportStrategy,
		DeleteStrategy:            reportStrategy,
		TableConvertor:            storage,
	}

	if err := storage.store.CompleteWithOptions(&generic.StoreOptions{RESTOptions: optsGetter}); err != nil {
		return nil, fmt.Errorf("failed to complete the storage of the IncidentReports: %w", err)
	}

	return storage, nil
}

// New implements rest.Storage.
func (r *REST) New() runtime.Object {
	return r.store.New()
}

// Destroy implements rest.Storage. It closes the storage.Interface of the reports.
func (r *REST) Destroy() {
	r.store.Destroy()
}

// Store returns the storage.Interface of the reports, which reads the database.
func (r *REST) Store() storage.Interface {
	return r.store.Storage.Storage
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

// Create stores a new report, and gives a new UUIDv7 name to a report with no name.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go: Store.create
func (r *REST) Create(
	ctx context.Context,
	obj runtime.Object,
	createValidation rest.ValidateObjectFunc,
	options *metav1.CreateOptions,
) (runtime.Object, error) {
	report := obj.(*incidentv1alpha1.IncidentReport)
	if report.Name == "" {
		name, err := uuid.NewV7()
		if err != nil {
			return nil, fmt.Errorf("failed to make the name of the IncidentReport: %w", err)
		}

		report.Name = name.String()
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

// List implements rest.Lister with at most MaxListLimit reports in a page, and in a list with no limit.
func (r *REST) List(ctx context.Context, opts *metainternalversion.ListOptions) (runtime.Object, error) {
	paged := opts != nil && opts.Limit > 0
	if paged {
		capped := *opts
		capped.Limit = min(opts.Limit, MaxListLimit)

		return r.store.List(ctx, &capped)
	}

	return r.listAll(ctx, opts)
}

// listAll returns the reports of a list with no limit at a revision not older than its resourceVersion, or BadRequest.
func (r *REST) listAll(ctx context.Context, opts *metainternalversion.ListOptions) (runtime.Object, error) {
	oneMore := &metainternalversion.ListOptions{}
	if opts != nil {
		oneMore = opts.DeepCopy()
	}

	oneMore.Limit = MaxListLimit + 1

	legacyMatch := oneMore.ResourceVersion != "" && oneMore.ResourceVersionMatch == ""
	if legacyMatch {
		oneMore.ResourceVersionMatch = metav1.ResourceVersionMatchNotOlderThan
	}

	list, err := r.store.List(ctx, oneMore)
	if err != nil {
		return nil, err
	}

	listMeta, err := meta.ListAccessor(list)
	if err != nil {
		return nil, fmt.Errorf("failed to read the metadata of the list: %w", err)
	}

	if meta.LenList(list) > MaxListLimit {
		message := fmt.Sprintf(
			"the list holds more than %d incidentreports: set a limit and follow the continue token",
			MaxListLimit,
		)

		return nil, apierrors.NewBadRequest(message)
	}

	if listMeta.GetContinue() != "" {
		return nil, apierrors.NewBadRequest("the selector of a list with no limit reads too many incidentreports")
	}

	return list, nil
}

// Watch implements rest.Watcher with a watch of the storage, while the replica serves fewer watches than its limit.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/filters/maxinflight.go: WithMaxInFlightLimit
func (r *REST) Watch(ctx context.Context, opts *metainternalversion.ListOptions) (watch.Interface, error) {
	select {
	case r.watches <- struct{}{}:
	default:
		message := fmt.Sprintf("the apiserver serves %d watches of IncidentReports, its limit", cap(r.watches))

		return nil, apierrors.NewTooManyRequests(message, retryAfterSeconds)
	}

	reportWatch, err := r.store.Watch(ctx, opts)
	if err != nil {
		r.releaseWatch()

		return nil, err
	}

	context.AfterFunc(ctx, r.releaseWatch)

	return reportWatch, nil
}

// releaseWatch frees the slot of a watch: the request of the watch ended, or the watch did not start.
func (r *REST) releaseWatch() {
	<-r.watches
}
