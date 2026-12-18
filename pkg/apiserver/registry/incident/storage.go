// Package incident serves the Incidents of the pipeline as the resource incidents of the API of the apiserver, and
// their status as the subresource incidents/status. It serves the Go types of the CRD in the group of the apiserver.
// The generic registry of k8s.io/apiserver serves them over a storage.Interface, with the semantics of the CRD:
// server-side apply, the status subresource, finalizers, the generation and watch. The RESTOptions select the
// storage.Interface, so a new backend needs no change here.
package incident

import (
	"context"
	"fmt"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/registry/customresource/tableconvertor"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage/names"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	pipelinev1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// Resource is the group and the resource of the Incidents of the apiserver.
var Resource = schema.GroupResource{Group: apiserver.GroupName, Resource: "incidents"}

// NewREST returns the storage of the resource incidents and of the subresource incidents/status. optsGetter gives
// the storage.Interface of the Incidents. The typer gives the kinds of the errors. The table of kubectl has the
// columns of a CRD with no printer column: the name and the age.
// Kubernetes: staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/etcd.go: NewStorage
func NewREST(typer runtime.ObjectTyper, optsGetter generic.RESTOptionsGetter) (*genericregistry.Store, *StatusREST,
	error) {
	table, err := tableconvertor.New([]apiextensionsv1.CustomResourceColumnDefinition{
		{Name: "Age", Type: "date", JSONPath: ".metadata.creationTimestamp"},
	})
	if err != nil {
		return nil, nil, err
	}

	strategy := strategy{ObjectTyper: typer, NameGenerator: names.SimpleNameGenerator}
	store := &genericregistry.Store{
		NewFunc:                   func() runtime.Object { return &pipelinev1alpha1.Incident{} },
		NewListFunc:               func() runtime.Object { return &pipelinev1alpha1.IncidentList{} },
		DefaultQualifiedResource:  Resource,
		SingularQualifiedResource: schema.GroupResource{Group: apiserver.GroupName, Resource: "incident"},
		CreateStrategy:            strategy,
		UpdateStrategy:            strategy,
		DeleteStrategy:            strategy,
		ResetFieldsStrategy:       strategy,
		TableConvertor:            table,
	}

	if err := store.CompleteWithOptions(&generic.StoreOptions{RESTOptions: optsGetter}); err != nil {
		return nil, nil, fmt.Errorf("failed to complete the storage of the Incidents: %w", err)
	}

	statusStore := *store
	statusStore.UpdateStrategy = statusStrategy{strategy}
	statusStore.ResetFieldsStrategy = statusStrategy{strategy}

	return store, &StatusREST{store: &statusStore}, nil
}

// StatusREST is the storage of the subresource incidents/status. It reads the Incident, and its update changes only
// the status.
// Kubernetes: staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/etcd.go: StatusREST
type StatusREST struct {
	store *genericregistry.Store
}

var (
	_ rest.Patcher             = &StatusREST{}
	_ rest.ResetFieldsStrategy = &StatusREST{}
	_ rest.TableConvertor      = &StatusREST{}
)

// New implements rest.Storage.
func (r *StatusREST) New() runtime.Object {
	return r.store.New()
}

// Destroy implements rest.Storage. The storage of the resource shares the store, and destroys it.
func (r *StatusREST) Destroy() {}

// Get implements rest.Getter. A patch reads the Incident first.
func (r *StatusREST) Get(ctx context.Context, name string, options *metav1.GetOptions) (runtime.Object, error) {
	return r.store.Get(ctx, name, options)
}

// Update implements rest.Updater. An update of a subresource never creates an Incident.
// Kubernetes: staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/etcd.go: StatusREST.Update
func (r *StatusREST) Update(ctx context.Context, name string, objInfo rest.UpdatedObjectInfo,
	createValidation rest.ValidateObjectFunc, updateValidation rest.ValidateObjectUpdateFunc, _ bool,
	options *metav1.UpdateOptions) (runtime.Object, bool, error) {
	return r.store.Update(ctx, name, objInfo, createValidation, updateValidation, false, options)
}

// GetResetFields implements rest.ResetFieldsStrategy: the fields that the status strategy resets.
func (r *StatusREST) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	return r.store.GetResetFields()
}

// ConvertToTable implements rest.TableConvertor, with the table of the resource.
func (r *StatusREST) ConvertToTable(ctx context.Context, object runtime.Object, tableOptions runtime.Object) (
	*metav1.Table, error) {
	return r.store.ConvertToTable(ctx, object, tableOptions)
}
