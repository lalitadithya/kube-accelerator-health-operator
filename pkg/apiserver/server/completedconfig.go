package server

import (
	"fmt"
	"sync"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/healthz"
	kubestorage "k8s.io/apiserver/pkg/storage"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// completedConfig holds the Config after Complete.
type completedConfig struct {
	// GenericConfig is the completed configuration of the generic server.
	GenericConfig genericapiserver.CompletedConfig
	// ExtraConfig is the completed configuration that the generic server does not have.
	ExtraConfig *ExtraConfig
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

// restStorage returns the storage of each resource of the API group that the configuration serves from the database.
func (c completedConfig) restStorage() (map[string]rest.Storage, error) {
	storage := map[string]rest.Storage{}

	servesDatabase := c.ExtraConfig.IncidentStorage != nil || c.ExtraConfig.ReportStorage != nil
	if !servesDatabase {
		return storage, nil
	}

	useStoreFeatures()

	if c.ExtraConfig.ReportStorage != nil {
		reportOptions := RESTOptions(incidentreport.Resource, c.ExtraConfig.ReportStorage)
		reportOptions.CountMetricPollPeriod = countMetricPollPeriod

		reports, err := incidentreport.NewREST(Scheme, reportOptions, c.ExtraConfig.Clock, c.ExtraConfig.HistoryMaxWatches)
		if err != nil {
			return nil, fmt.Errorf("failed to create the storage of the IncidentReports: %w", err)
		}

		storage["incidentreports"] = reports
	}

	if c.ExtraConfig.IncidentStorage != nil {
		options := RESTOptions(incident.Resource, mvcc.WithWatchCache(c.ExtraConfig.IncidentStorage))
		options.EnableGarbageCollection = true
		options.CountMetricPollPeriod = countMetricPollPeriod

		incidents, status, err := incident.NewREST(
			Scheme,
			options,
			c.ExtraConfig.IncidentController,
			c.ExtraConfig.IncidentControllerUser,
		)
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
