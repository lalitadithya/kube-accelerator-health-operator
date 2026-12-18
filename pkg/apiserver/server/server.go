// Package server is the apiserver. Its aggregated API server serves the
// IncidentReports in the API group api.accelerator-health.node.x-k8s.io,
// with the generic API server of k8s.io/apiserver. It can also serve the
// Incidents in this group. The kube-apiserver sends the requests of this group
// to it, as an APIService tells it. The configuration selects the storage of
// each resource. It also serves the preflight admission webhook. The gRPC
// server of the incident service runs in the same process (see
// Server.PrepareRun).
package server

import (
	"errors"
	"fmt"
	"net/http"
	"sync"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/endpoints/openapi"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/registry/rest"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/healthz"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/install"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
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
// definition the group, version and kind of its served version. The namer uses
// a scheme with no internal version. Each Go type of the API is also its
// internal version. A scheme with that version also names it in the extension
// of the kind.
func NewDefinitionNamer() *openapi.DefinitionNamer {
	served := runtime.NewScheme()
	utilruntime.Must(v1alpha1.AddIncidentReportsToScheme(served))
	served.AddKnownTypes(v1alpha1.APIGroupVersion, &v1alpha1.Incident{}, &v1alpha1.IncidentList{})
	metav1.AddToGroupVersion(served, schema.GroupVersion{Version: "v1"})

	return openapi.NewDefinitionNamer(served)
}

// ExtraConfig is the configuration of the apiserver that the generic server
// does not have.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: ExtraConfig
type ExtraConfig struct {
	// ReportsStorage keeps the IncidentReports. New fails when it is nil.
	ReportsStorage generic.StorageDecorator

	// IncidentsStorage keeps the Incidents. New fails when it is nil and
	// ServeIncidents is true.
	IncidentsStorage generic.StorageDecorator

	// Clock gives the creation time of a report, and its age in the table of
	// kubectl. Complete sets the real clock when it is nil.
	Clock clock.PassiveClock

	// Disconnect closes the connections that the storages share, for example
	// the client of MongoDB. The server calls it after it closes the
	// storages. It can be nil.
	Disconnect func()

	// ServeIncidents serves the Incidents, and their status, in the group of
	// the apiserver.
	ServeIncidents bool
}

// RESTOptions returns the options of the generic registry of a resource of
// the apiserver. The storage keeps the JSON of v1alpha1, under the prefix of
// the resource, and the decorator gives the storage. With a watch cache, the
// cache keeps the events of the default window of etcd3.
func RESTOptions(resource schema.GroupResource, decorator generic.StorageDecorator) generic.RESTOptions {
	return generic.RESTOptions{
		StorageConfig: &storagebackend.ConfigForResource{
			Codec:               Codecs.LegacyCodec(v1alpha1.APIGroupVersion),
			EncodeVersioner:     v1alpha1.APIGroupVersion,
			EventsHistoryWindow: storagebackend.DefaultEventsHistoryWindow,
			GroupResource:       resource,
		},
		Decorator:      decorator,
		ResourcePrefix: resource.Resource,
	}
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

// New returns the server with the API of the apiserver, and the storage of the
// IncidentReports. The generic server has no delegate: it answers NotFound to
// the paths of other groups. With ServeIncidents, it also serves incidents and
// incidents/status.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: completedConfig.New
// metrics-server: pkg/api/install.go: Build
func (c completedConfig) New() (*Server, error) {
	if c.ExtraConfig.ReportsStorage == nil {
		return nil, errors.New("the apiserver needs a storage of the IncidentReports")
	}

	if c.ExtraConfig.ServeIncidents && c.ExtraConfig.IncidentsStorage == nil {
		return nil, errors.New("the apiserver needs a storage of the Incidents to serve them")
	}

	reports, storage, err := c.restStorage()
	if err != nil {
		c.disconnect()

		return nil, err
	}

	server, err := c.install(storage)
	if err != nil {
		// The storages close, then the connections that they share.
		for _, s := range storage {
			s.Destroy()
		}

		c.disconnect()

		return nil, err
	}

	return &Server{GenericAPIServer: server, Reports: reports}, nil
}

// install returns the generic server with the API group of the storages.
func (c completedConfig) install(storage map[string]rest.Storage) (*genericapiserver.GenericAPIServer, error) {
	server, err := c.GenericConfig.New("apiserver", genericapiserver.NewEmptyDelegate())
	if err != nil {
		return nil, fmt.Errorf("failed to create the generic API server: %w", err)
	}

	apiGroupInfo := genericapiserver.NewDefaultAPIGroupInfo(v1alpha1.APIGroupName, Scheme, metav1.ParameterCodec, Codecs)
	apiGroupInfo.VersionedResourcesStorageMap[v1alpha1.APIGroupVersion.Version] = storage

	if err := server.InstallAPIGroup(&apiGroupInfo); err != nil {
		return nil, fmt.Errorf("failed to install the API group %s: %w", v1alpha1.APIGroupName, err)
	}

	// The preflight admission webhook of the lifecycle stage. The kube-apiserver calls a webhook with no credentials,
	// so the authorization allows its path to the anonymous user, as it allows the health paths.
	server.Handler.NonGoRestfulMux.Handle(preflight.Path, preflight.NewWebhook().Handler())

	// The server destroys the storages of the API group first, in the order of the registration.
	if c.ExtraConfig.Disconnect != nil {
		server.RegisterDestroyFunc(sync.OnceFunc(c.ExtraConfig.Disconnect))
	}

	if err := server.AddReadyzChecks(readinessChecks(storage)...); err != nil {
		return nil, fmt.Errorf("failed to add the readiness checks of the storage: %w", err)
	}

	return server, nil
}

// disconnect closes the connections that the storages share.
func (c completedConfig) disconnect() {
	if c.ExtraConfig.Disconnect != nil {
		c.ExtraConfig.Disconnect()
	}
}

// restStorage returns the storage of each resource of the API group: the
// IncidentReports, and with ServeIncidents, the Incidents and their status. It
// also returns the storage of the IncidentReports alone.
func (c completedConfig) restStorage() (*incidentreport.REST, map[string]rest.Storage, error) {
	reports, err := incidentreport.NewREST(Scheme, RESTOptions(incidentreport.Resource,
		c.ExtraConfig.ReportsStorage), c.ExtraConfig.Clock)
	if err != nil {
		return nil, nil, err
	}

	storage := map[string]rest.Storage{"incidentreports": reports}

	if c.ExtraConfig.ServeIncidents {
		// As in the kube-apiserver, a delete with a propagation policy adds
		// the finalizer of the garbage collector.
		options := RESTOptions(incident.Resource, c.ExtraConfig.IncidentsStorage)
		options.EnableGarbageCollection = true

		incidents, status, err := incident.NewREST(Scheme, options)
		if err != nil {
			reports.Destroy()

			return nil, nil, err
		}

		storage["incidents"] = incidents
		storage["incidents/status"] = status
	}

	return reports, storage, nil
}

// readinessChecks returns the checks of /readyz of the storages behind the watch cache: the storage of the Incidents.
// The check is the readiness of the cache. The cache is not ready until its first list, and from each error of its
// watch until its next list. The reports have no cache, so they have no check.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/genericapiserver.go: registerStorageReadinessCheck
func readinessChecks(storage map[string]rest.Storage) []healthz.HealthChecker {
	incidents, ok := storage["incidents"].(rest.StorageWithReadiness)
	if !ok {
		return nil
	}

	return []healthz.HealthChecker{healthz.NamedCheck("storage-incidents", func(*http.Request) error {
		return incidents.ReadinessCheck()
	})}
}
