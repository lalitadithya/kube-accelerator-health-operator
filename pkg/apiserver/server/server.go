package server

import (
	"time"

	"fmt"
	"net/http"
	"sync"
	"sync/atomic"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
)

var (
	// Scheme has the types of the API of the apiserver, and the options of get and list.
	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Scheme
	Scheme = runtime.NewScheme()

	// Codecs serialize the types of Scheme.
	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Codecs
	Codecs = serializer.NewCodecFactory(Scheme)
)

// init installs the API of the apiserver in Scheme, and the options of get and list in the empty group v1.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: init
// metrics-server: pkg/api/install.go: init
func init() {
	install.Install(Scheme)
	metav1.AddToGroupVersion(Scheme, schema.GroupVersion{Version: "v1"})
}

// NewDefinitionNamer returns the namer of the OpenAPI definitions: the group, version and kind of the served version.
func NewDefinitionNamer() *openapi.DefinitionNamer {
	served := runtime.NewScheme()
	v1alpha1.AddServedTypes(served, v1alpha1.APIGroupVersion)
	metav1.AddToGroupVersion(served, v1alpha1.APIGroupVersion)
	metav1.AddToGroupVersion(served, schema.GroupVersion{Version: "v1"})

	return openapi.NewDefinitionNamer(served)
}

// ExtraConfig is the configuration of the apiserver that the generic server does not have.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: ExtraConfig
type ExtraConfig struct {
	// Storage gives the storage of each resource, such as a collection of MongoDB, or nil for no API group.
	Storage generic.StorageDecorator

	// Clock gives the creation time of a report, and its age in the table of kubectl.
	Clock clock.PassiveClock

	// Disconnect closes the connections that the storages share, after the storages close; it can be nil.
	Disconnect func()

	// CountMetricPollPeriod is the period of the count of the objects of each resource, for apiserver_storage_objects.
	CountMetricPollPeriod time.Duration

	// IncidentController is the username of the incident controller, which writes the spec as IncidentController.
	IncidentController string
}

// defaultCountMetricPollPeriod is the period of the count of the objects of each resource of the kube-apiserver.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/options/etcd.go: NewEtcdOptions
const defaultCountMetricPollPeriod = time.Minute

// RESTOptions returns the options of the generic registry of a resource, with the JSON of v1alpha1 and the decorator.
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
	// GenericConfig is the configuration of the generic server.
	GenericConfig *genericapiserver.RecommendedConfig
	// ExtraConfig is the configuration that the generic server does not have.
	ExtraConfig ExtraConfig
}

// completedConfig holds the Config after Complete.
type completedConfig struct {
	// GenericConfig is the completed configuration of the generic server.
	GenericConfig genericapiserver.CompletedConfig
	// ExtraConfig is the completed configuration that the generic server does not have.
	ExtraConfig *ExtraConfig
}

// CompletedConfig is the Config after Complete.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: CompletedConfig
type CompletedConfig struct {
	// completedConfig is private, so that a CompletedConfig comes only from Complete.
	*completedConfig
}

// Complete fills in the fields that have no value. It changes cfg.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Config.Complete
func (cfg *Config) Complete() CompletedConfig {
	if cfg.ExtraConfig.Clock == nil {
		cfg.ExtraConfig.Clock = clock.RealClock{}
	}

	if cfg.ExtraConfig.CountMetricPollPeriod <= 0 {
		cfg.ExtraConfig.CountMetricPollPeriod = defaultCountMetricPollPeriod
	}

	return CompletedConfig{&completedConfig{
		GenericConfig: cfg.GenericConfig.Complete(),
		ExtraConfig:   &cfg.ExtraConfig,
	}}
}

// New returns the server, with the API group of the apiserver when the configuration has a storage.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: completedConfig.New
// metrics-server: pkg/api/install.go: Build
func (c completedConfig) New() (*Server, error) {
	storage, err := c.restStorage()
	if err != nil {
		c.disconnect()

		return nil, err
	}

	server, err := c.install(storage)
	if err != nil {
		for _, s := range storage {
			s.Destroy()
		}

		c.disconnect()

		return nil, err
	}

	return &Server{GenericAPIServer: server}, nil
}

// install returns the generic server with the API group of the storages, when it has storages.
func (c completedConfig) install(storage map[string]rest.Storage) (*genericapiserver.GenericAPIServer, error) {
	server, err := c.GenericConfig.New("apiserver", genericapiserver.NewEmptyDelegate())
	if err != nil {
		return nil, fmt.Errorf("failed to create the generic API server: %w", err)
	}

	if len(storage) > 0 {
		apiGroupInfo := genericapiserver.NewDefaultAPIGroupInfo(v1alpha1.APIGroupName, Scheme, metav1.ParameterCodec,
			Codecs)
		apiGroupInfo.VersionedResourcesStorageMap[v1alpha1.APIGroupVersion.Version] = storage

		if err := server.InstallAPIGroup(&apiGroupInfo); err != nil {
			return nil, fmt.Errorf("failed to install the API group %s: %w", v1alpha1.APIGroupName, err)
		}
	}

	server.Handler.NonGoRestfulMux.Handle(preflight.Path, preflight.NewWebhook().Handler())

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

// restStorage returns the storage of each resource of the API group, or none with no storage in the configuration.
func (c completedConfig) restStorage() (map[string]rest.Storage, error) {
	if c.ExtraConfig.Storage == nil {
		return nil, nil
	}

	useStoreFeatures()

	reportOptions := RESTOptions(incidentreport.Resource, c.ExtraConfig.Storage)
	reportOptions.CountMetricPollPeriod = c.ExtraConfig.CountMetricPollPeriod

	reports, err := incidentreport.NewREST(Scheme, reportOptions, c.ExtraConfig.Clock)
	if err != nil {
		return nil, err
	}

	options := RESTOptions(incident.Resource, mvcc.WithWatchCache(c.ExtraConfig.Storage))
	options.EnableGarbageCollection = true
	options.CountMetricPollPeriod = c.ExtraConfig.CountMetricPollPeriod

	incidents, status, err := incident.NewREST(Scheme, options, c.ExtraConfig.IncidentController)
	if err != nil {
		reports.Destroy()

		return nil, err
	}

	return map[string]rest.Storage{"incidentreports": reports, "incidents": incidents, "incidents/status": status},
		nil
}

// readinessChecks returns the check of /readyz of the Incidents, which fails until the first list of their cache.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/storage_readiness_hook.go: StorageReadinessHook.Hook
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/delegator.go: shouldDelegateListOnNotReadyCache
func readinessChecks(storage map[string]rest.Storage) []healthz.HealthChecker {
	incidents, ok := storage["incidents"].(rest.StorageWithReadiness)
	if !ok {
		return nil
	}

	var listed atomic.Bool

	return []healthz.HealthChecker{healthz.NamedCheck("storage-incidents", func(*http.Request) error {
		if listed.Load() {
			return nil
		}

		if err := incidents.ReadinessCheck(); err != nil {
			return err
		}

		listed.Store(true)

		return nil
	})}
}
