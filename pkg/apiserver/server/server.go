package server

import (
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apiserver/pkg/audit"
	"k8s.io/apiserver/pkg/endpoints/openapi"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/healthz"
	kubestorage "k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/install"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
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
	incidentv1alpha1.AddServedTypes(served, incidentv1alpha1.APIGroupVersion)
	metav1.AddToGroupVersion(served, incidentv1alpha1.APIGroupVersion)
	metav1.AddToGroupVersion(served, schema.GroupVersion{Version: "v1"})

	return openapi.NewDefinitionNamer(served)
}

// ExtraConfig is the configuration of the apiserver that the generic server does not have.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: ExtraConfig
type ExtraConfig struct {
	// Storage gives the storage of each resource, such as tables of PostgreSQL, or nil for no API group.
	Storage generic.StorageDecorator

	// ServeIncidents serves the Incidents and their status from Storage.
	ServeIncidents bool

	// ServeReports serves the IncidentReports from Storage.
	ServeReports bool

	// Clock gives the creation time of a report, and its age in the table of kubectl.
	Clock clock.PassiveClock

	// Disconnect closes the connections that the storages share, after the storages close.
	Disconnect func()

	// ShutdownStorage starts the shutdown of the writes of the storages, at the start of the shutdown of the server.
	ShutdownStorage func()

	// IncidentController is the agent of the incident controller as namespace/name: the service account of its writes.
	IncidentController string

	// AuditPolicy decides the level of the audit event of each call of the incident gRPC API, or is nil for no audit.
	AuditPolicy audit.PolicyRuleEvaluator

	// HistoryMaxWatches is the most watches of the IncidentReports that the server serves at one time.
	HistoryMaxWatches int

	// DatabaseProbePeriod is the time between two reads of the database for /readyz, with a storage.
	DatabaseProbePeriod time.Duration
}

// storageShutdownHook is the name of the pre-shutdown hook that starts the shutdown of the writes of the storages.
const storageShutdownHook = "shut-down-storage-writes"

// countMetricPollPeriod is the period of the count of the objects of each resource.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/options/etcd.go: NewEtcdOptions
const countMetricPollPeriod = time.Minute

// RESTOptions returns the options of the generic registry of a resource, with the JSON of v1alpha1 and the decorator.
func RESTOptions(resource schema.GroupResource, decorator generic.StorageDecorator) generic.RESTOptions {
	return generic.RESTOptions{
		StorageConfig: &storagebackend.ConfigForResource{
			Codec:               Codecs.LegacyCodec(incidentv1alpha1.APIGroupVersion),
			EncodeVersioner:     incidentv1alpha1.APIGroupVersion,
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

// Complete completes the configuration of the generic server.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Config.Complete
func (cfg *Config) Complete() CompletedConfig {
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
		c.ExtraConfig.Disconnect()

		return nil, fmt.Errorf("failed to create the storages: %w", err)
	}

	server, err := c.install(storage)
	if err != nil {
		for _, s := range storage {
			s.Destroy()
		}

		c.ExtraConfig.Disconnect()

		return nil, fmt.Errorf("failed to make the generic server: %w", err)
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
		apiGroupInfo := genericapiserver.NewDefaultAPIGroupInfo(
			incidentv1alpha1.APIGroupName,
			Scheme,
			metav1.ParameterCodec,
			Codecs,
		)
		apiGroupInfo.VersionedResourcesStorageMap[incidentv1alpha1.APIGroupVersion.Version] = storage

		if err := server.InstallAPIGroup(&apiGroupInfo); err != nil {
			return nil, fmt.Errorf("failed to install the API group %s: %w", incidentv1alpha1.APIGroupName, err)
		}
	}

	server.RegisterDestroyFunc(sync.OnceFunc(c.ExtraConfig.Disconnect))

	shutdownStorage := func() error {
		c.ExtraConfig.ShutdownStorage()

		return nil
	}

	if err := server.AddPreShutdownHook(storageShutdownHook, shutdownStorage); err != nil {
		return nil, fmt.Errorf("failed to add the hook %s: %w", storageShutdownHook, err)
	}

	if err := c.addReadinessChecks(server, storage); err != nil {
		return nil, fmt.Errorf("failed to add the readiness checks of the storage: %w", err)
	}

	return server, nil
}

// useStoreFeatures makes the feature checker of k8s.io/apiserver report RequestWatchProgress, once in the process.
var useStoreFeatures = sync.OnceFunc(func() { mvcc.UseStoreFeatures() })

// restStorage returns the storage of each resource of the API group that the configuration serves from its Storage.
func (c completedConfig) restStorage() (map[string]rest.Storage, error) {
	storage := map[string]rest.Storage{}

	if c.ExtraConfig.Storage == nil {
		return storage, nil
	}

	useStoreFeatures()

	if c.ExtraConfig.ServeReports {
		reportOptions := RESTOptions(incidentreport.Resource, mvcc.Immutable(c.ExtraConfig.Storage))
		reportOptions.CountMetricPollPeriod = countMetricPollPeriod

		reports, err := incidentreport.NewREST(Scheme, reportOptions, c.ExtraConfig.Clock, c.ExtraConfig.HistoryMaxWatches)
		if err != nil {
			return nil, fmt.Errorf("failed to create the storage of the IncidentReports: %w", err)
		}

		storage["incidentreports"] = reports
	}

	if c.ExtraConfig.ServeIncidents {
		options := RESTOptions(incident.Resource, mvcc.WithWatchCache(c.ExtraConfig.Storage))
		options.EnableGarbageCollection = true
		options.CountMetricPollPeriod = countMetricPollPeriod

		incidents, status, err := incident.NewREST(Scheme, options, c.ExtraConfig.IncidentController)
		if err != nil {
			for _, s := range storage {
				s.Destroy()
			}

			return nil, fmt.Errorf("failed to create the storage of the Incidents: %w", err)
		}

		storage["incidents"] = incidents
		storage["incidents/status"] = status
	}

	return storage, nil
}

// databaseProbeHook is the name of the post-start hook that starts the reads of the database for /readyz.
const databaseProbeHook = "start-storage-database-probe"

// addReadinessChecks adds the checks of /readyz of the storage: the first list of the cache, and the database reads.
func (c completedConfig) addReadinessChecks(
	server *genericapiserver.GenericAPIServer,
	storage map[string]rest.Storage,
) error {
	incidents, servesIncidents := storage["incidents"].(*genericregistry.Store)
	reports, servesReports := storage["incidentreports"].(*incidentreport.REST)

	var probed kubestorage.Interface

	switch {
	case servesIncidents:
		probed = incidents.Storage.Storage
	case servesReports:
		probed = reports.Store()
	default:
		return nil
	}

	databaseCheck, err := c.startDatabaseProbe(server, probed)
	if err != nil {
		return err
	}

	var checks []healthz.HealthChecker

	if servesIncidents {
		checks = append(checks, incidentsCheck(incidents))
	}

	checks = append(checks, databaseCheck)

	if err := server.AddReadyzChecks(checks...); err != nil {
		return fmt.Errorf("failed to add the checks: %w", err)
	}

	return nil
}

// startDatabaseProbe adds the hook that starts the reads of probed, and returns the check of their result.
func (c completedConfig) startDatabaseProbe(
	server *genericapiserver.GenericAPIServer,
	probed kubestorage.Interface,
) (healthz.HealthChecker, error) {
	period := c.ExtraConfig.DatabaseProbePeriod
	if period <= 0 {
		return nil, fmt.Errorf("the period of the reads of the database must be positive, got %s", period)
	}

	probe := newDatabaseProbe(probed, period)

	startProbe := func(hook genericapiserver.PostStartHookContext) error {
		go probe.run(hook)

		return nil
	}

	if err := server.AddPostStartHook(databaseProbeHook, startProbe); err != nil {
		return nil, fmt.Errorf("failed to add the hook %s: %w", databaseProbeHook, err)
	}

	return healthz.NamedCheck("storage-database", probe.check), nil
}

// incidentsCheck returns the check of the first list of the watch cache of the Incidents.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/storage_readiness_hook.go: StorageReadinessHook.Hook
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/delegator.go: shouldDelegateListOnNotReadyCache
func incidentsCheck(incidents *genericregistry.Store) healthz.HealthChecker {
	var listed atomic.Bool

	return healthz.NamedCheck("storage-incidents", func(*http.Request) error {
		if listed.Load() {
			return nil
		}

		if err := incidents.ReadinessCheck(); err != nil {
			return fmt.Errorf("failed to fill the watch cache of the Incidents: %w", err)
		}

		listed.Store(true)

		return nil
	})
}
