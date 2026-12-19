// Package server is the apiserver, with the generic API server of
// k8s.io/apiserver. It serves the preflight admission webhook, and the health
// and metrics endpoints. With a storage, it is also an aggregated API server:
// it serves the Incidents and the IncidentReports in the API group
// api.accelerator-health.node.x-k8s.io, from that storage. The kube-apiserver
// sends the requests of this group to it, as an APIService tells it. The gRPC
// server of the incident service runs in the same process (see
// Server.PrepareRun).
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
	v1alpha1.AddServedTypes(served, v1alpha1.APIGroupVersion)
	metav1.AddToGroupVersion(served, v1alpha1.APIGroupVersion)
	metav1.AddToGroupVersion(served, schema.GroupVersion{Version: "v1"})

	return openapi.NewDefinitionNamer(served)
}

// ExtraConfig is the configuration of the apiserver that the generic server
// does not have.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: ExtraConfig
type ExtraConfig struct {
	// Storage keeps the Incidents and the IncidentReports, each in the
	// storage of its resource, such as the collections of MongoDB. With no
	// Storage, the server serves no API group.
	Storage generic.StorageDecorator

	// Clock gives the creation time of a report, and its age in the table of
	// kubectl. Complete sets the real clock when it is nil.
	Clock clock.PassiveClock

	// Disconnect closes the connections that the storages share, for example
	// the client of MongoDB. The server calls it after it closes the
	// storages. It can be nil.
	Disconnect func()

	// CountMetricPollPeriod is the period of the count of the objects of
	// each resource, for the metric apiserver_storage_objects. Complete sets
	// the default of the kube-apiserver, one minute, when it is zero.
	CountMetricPollPeriod time.Duration
}

// defaultCountMetricPollPeriod is the period of the count of the objects of
// each resource of the kube-apiserver.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/options/etcd.go: NewEtcdOptions
const defaultCountMetricPollPeriod = time.Minute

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

	if cfg.ExtraConfig.CountMetricPollPeriod <= 0 {
		cfg.ExtraConfig.CountMetricPollPeriod = defaultCountMetricPollPeriod
	}

	return CompletedConfig{&completedConfig{
		GenericConfig: cfg.GenericConfig.Complete(),
		ExtraConfig:   &cfg.ExtraConfig,
	}}
}

// New returns the server. With a storage, the generic server serves the API
// group of the apiserver: incidentreports, incidents and incidents/status.
// With no storage, it serves no API group. The generic server has no delegate:
// it answers NotFound to the paths of other groups.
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
		// The storages close, then the connections that they share.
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
// IncidentReports, the Incidents and their status. The Incidents are behind
// the watch cache, which also serves the streamed lists and the consistent
// lists (see useStoreFeatures). The IncidentReports serve no watch, so they
// need no cache. With no storage in the configuration, it returns none.
func (c completedConfig) restStorage() (map[string]rest.Storage, error) {
	if c.ExtraConfig.Storage == nil {
		return nil, nil
	}

	useStoreFeatures()

	// The generic registry counts the objects of each resource for apiserver_storage_objects, as in the
	// kube-apiserver.
	reportOptions := RESTOptions(incidentreport.Resource, c.ExtraConfig.Storage)
	reportOptions.CountMetricPollPeriod = c.ExtraConfig.CountMetricPollPeriod

	reports, err := incidentreport.NewREST(Scheme, reportOptions, c.ExtraConfig.Clock)
	if err != nil {
		return nil, err
	}

	// As in the kube-apiserver, a delete with a propagation policy adds the
	// finalizer of the garbage collector.
	options := RESTOptions(incident.Resource, mvcc.WithWatchCache(c.ExtraConfig.Storage))
	options.EnableGarbageCollection = true
	options.CountMetricPollPeriod = c.ExtraConfig.CountMetricPollPeriod

	incidents, status, err := incident.NewREST(Scheme, options)
	if err != nil {
		reports.Destroy()

		return nil, err
	}

	return map[string]rest.Storage{"incidentreports": reports, "incidents": incidents, "incidents/status": status},
		nil
}

// readinessChecks returns the checks of /readyz of the storages behind the watch cache: the storage of the Incidents.
// The check fails until the first list of the cache, and then it stays ready, as the storage readiness hook of the
// kube-apiserver does. The reports have no cache, so they have no check.
//
// After an error of its watch, for example at a failover of MongoDB, the cache lists again. A check that follows the
// cache all the time then takes each replica out of its Service at the same time. While the cache lists again, a
// watch and a streamed list get 429, and the clients try again. A consistent list with a selector or with no limit
// also gets 429. A consistent list with a limit and no selector, and each get, go to MongoDB.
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
