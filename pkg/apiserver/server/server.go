// Package server is the aggregated API server of the apiserver. It serves the
// IncidentReports of a store in the API group
// apiserver.accelerator-health.node.x-k8s.io, with the generic API server of
// k8s.io/apiserver. It can also serve the Incidents in this group. The
// kube-apiserver sends the requests of this group to it, as an APIService
// tells it.
package server

import (
	"errors"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/endpoints/openapi"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/registry/rest"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/install"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	pipelinev1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/memory"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/store"
)

var (
	// Scheme has the types of the API of the apiserver, and the options of get
	// and list.
	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Scheme
	Scheme = runtime.NewScheme()

	// Codecs serialize the types of Scheme.
	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Codecs
	Codecs = serializer.NewCodecFactory(Scheme)
)

// init installs the API of the apiserver in Scheme. The generic server decodes
// the options of get and list as the version v1 of the empty group.
// AddToGroupVersion also adds the types of discovery and of the errors.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: init
// metrics-server: pkg/api/install.go: init
func init() {
	install.Install(Scheme)
	metav1.AddToGroupVersion(Scheme, schema.GroupVersion{Version: "v1"})
}

// NewDefinitionNamer returns the namer of the OpenAPI definitions. It gives a
// definition the group, version and kind of its served version. It knows no
// internal version: the Go type of an Incident is also its internal version,
// and the extension of the kind would name that version too.
func NewDefinitionNamer() *openapi.DefinitionNamer {
	served := runtime.NewScheme()
	utilruntime.Must(v1alpha1.AddToScheme(served))
	served.AddKnownTypes(v1alpha1.SchemeGroupVersion, &pipelinev1alpha1.Incident{}, &pipelinev1alpha1.IncidentList{})
	metav1.AddToGroupVersion(served, schema.GroupVersion{Version: "v1"})

	return openapi.NewDefinitionNamer(served)
}

// ExtraConfig is the configuration of the apiserver that the generic server
// does not have.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: ExtraConfig
type ExtraConfig struct {
	// Store holds the IncidentReports. New fails when it is nil.
	Store store.Store

	// Clock gives the creation time of a report, and its age in the table of
	// kubectl. Complete sets the real clock when it is nil.
	Clock clock.PassiveClock

	// ServeIncidents serves the Incidents, and their status, in the group of
	// the apiserver. The apiserver keeps them in memory, so a restart loses
	// them.
	ServeIncidents bool
}

// Config is the configuration of the apiserver.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Config
type Config struct {
	GenericConfig *genericapiserver.RecommendedConfig
	ExtraConfig   ExtraConfig
}

type completedConfig struct {
	GenericConfig genericapiserver.CompletedConfig
	ExtraConfig   *ExtraConfig
}

// CompletedConfig is the Config after Complete.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: CompletedConfig
type CompletedConfig struct {
	// Only this package can create the private pointer, so a CompletedConfig
	// comes from Complete.
	*completedConfig
}

// Complete fills in the fields that have no value. It changes cfg.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Config.Complete
func (cfg *Config) Complete() CompletedConfig {
	if cfg.ExtraConfig.Clock == nil {
		cfg.ExtraConfig.Clock = clock.RealClock{}
	}

	return CompletedConfig{&completedConfig{
		GenericConfig: cfg.GenericConfig.Complete(),
		ExtraConfig:   &cfg.ExtraConfig,
	}}
}

// New returns the generic server with the API of the apiserver. The server has
// no delegate: it answers NotFound to the paths of other groups. With
// ServeIncidents, it also serves incidents and incidents/status.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: completedConfig.New
// metrics-server: pkg/api/install.go: Build
func (c completedConfig) New() (*genericapiserver.GenericAPIServer, error) {
	if c.ExtraConfig.Store == nil {
		return nil, errors.New("the apiserver needs a store of the IncidentReports")
	}

	server, err := c.GenericConfig.New("apiserver", genericapiserver.NewEmptyDelegate())
	if err != nil {
		return nil, fmt.Errorf("failed to create the generic API server: %w", err)
	}

	storage := map[string]rest.Storage{
		"incidentreports": incidentreport.NewREST(c.ExtraConfig.Store, Scheme, c.ExtraConfig.Clock),
	}

	if c.ExtraConfig.ServeIncidents {
		// The store of the Incidents is in memory, and keeps them as the JSON
		// of v1alpha1. A later backend replaces only the decorator. As in the
		// kube-apiserver, a delete with a propagation policy adds the
		// finalizer of the garbage collector.
		incidents, status, err := incident.NewREST(Scheme, generic.RESTOptions{
			StorageConfig: &storagebackend.ConfigForResource{
				Config: storagebackend.Config{Codec: Codecs.LegacyCodec(v1alpha1.SchemeGroupVersion),
					EncodeVersioner: v1alpha1.SchemeGroupVersion},
				GroupResource: incident.Resource,
			},
			Decorator:               memory.Decorator,
			EnableGarbageCollection: true,
			ResourcePrefix:          incident.Resource.Resource,
		})
		if err != nil {
			return nil, err
		}

		storage["incidents"] = incidents
		storage["incidents/status"] = status
	}

	apiGroupInfo := genericapiserver.NewDefaultAPIGroupInfo(apiserver.GroupName, Scheme, metav1.ParameterCodec, Codecs)
	apiGroupInfo.VersionedResourcesStorageMap[v1alpha1.SchemeGroupVersion.Version] = storage

	if err := server.InstallAPIGroup(&apiGroupInfo); err != nil {
		return nil, fmt.Errorf("failed to install the API group %s: %w", apiserver.GroupName, err)
	}

	return server, nil
}
