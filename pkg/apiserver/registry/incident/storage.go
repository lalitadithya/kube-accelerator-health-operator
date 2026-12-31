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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Resource is the group and the resource of the Incidents of the apiserver.
var Resource = schema.GroupResource{Group: incidentv1alpha1.APIGroupName, Resource: "incidents"}

// Columns are the columns of the table of the Incidents: the printer columns of the CustomResourceDefinition.
var Columns = []apiextensionsv1.CustomResourceColumnDefinition{
	{Name: "Paused", Type: "boolean", JSONPath: ".spec.responsePaused"},
	{Name: "Quarantined", Type: stringColumn, JSONPath: `.status.conditions[?(@.type=="Quarantined")].reason`},
	{Name: "Drained", Type: stringColumn, JSONPath: `.status.conditions[?(@.type=="Drained")].reason`},
	{Name: "LogCollected", Type: stringColumn, JSONPath: `.status.conditions[?(@.type=="LogCollected")].reason`},
	{Name: "Remediated", Type: stringColumn, JSONPath: `.status.conditions[?(@.type=="Remediated")].reason`},
	{Name: "Age", Type: "date", JSONPath: ".metadata.creationTimestamp"},
}

// NewREST returns the storage of the incidents and of incidents/status, with the agent and user of the controller.
// Kubernetes: staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/etcd.go: NewStorage
func NewREST(
	typer runtime.ObjectTyper,
	optsGetter generic.RESTOptionsGetter,
	incidentController string,
	incidentControllerUser string,
) (*genericregistry.Store, *StatusREST, error) {
	table, err := tableconvertor.New(Columns)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the table convertor: %w", err)
	}

	incidentStrategy := strategy{
		ObjectTyper:            typer,
		NameGenerator:          names.SimpleNameGenerator,
		incidentController:     incidentController,
		incidentControllerUser: incidentControllerUser,
	}

	store := &genericregistry.Store{
		NewFunc:                   func() runtime.Object { return &incidentv1alpha1.Incident{} },
		NewListFunc:               func() runtime.Object { return &incidentv1alpha1.IncidentList{} },
		DefaultQualifiedResource:  Resource,
		SingularQualifiedResource: schema.GroupResource{Group: incidentv1alpha1.APIGroupName, Resource: "incident"},
		CreateStrategy:            incidentStrategy,
		UpdateStrategy:            incidentStrategy,
		DeleteStrategy:            incidentStrategy,
		ResetFieldsStrategy:       incidentStrategy,
		TableConvertor:            table,
	}

	if err := store.CompleteWithOptions(&generic.StoreOptions{RESTOptions: optsGetter}); err != nil {
		return nil, nil, fmt.Errorf("failed to complete the storage of the Incidents: %w", err)
	}

	statusStore := *store
	statusStore.UpdateStrategy = statusStrategy{incidentStrategy}
	statusStore.ResetFieldsStrategy = statusStrategy{incidentStrategy}

	return store, &StatusREST{store: &statusStore}, nil
}

// StatusREST is the storage of the subresource incidents/status, whose update changes only the status.
// Kubernetes: staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/etcd.go: StatusREST
type StatusREST struct {
	// store is the store of the resource, with the strategies of the status.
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
func (r *StatusREST) Update(
	ctx context.Context,
	name string,
	objInfo rest.UpdatedObjectInfo,
	createValidation rest.ValidateObjectFunc,
	updateValidation rest.ValidateObjectUpdateFunc,
	_ bool,
	options *metav1.UpdateOptions,
) (runtime.Object, bool, error) {
	return r.store.Update(ctx, name, objInfo, createValidation, updateValidation, false, options)
}

// GetResetFields implements rest.ResetFieldsStrategy: the fields that the status strategy resets.
func (r *StatusREST) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	return r.store.GetResetFields()
}

// ConvertToTable implements rest.TableConvertor, with the table of the resource.
func (r *StatusREST) ConvertToTable(
	ctx context.Context,
	object runtime.Object,
	tableOptions runtime.Object,
) (*metav1.Table, error) {
	return r.store.ConvertToTable(ctx, object, tableOptions)
}
