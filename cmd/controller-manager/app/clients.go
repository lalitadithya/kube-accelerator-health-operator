package app

import (
	"fmt"
	"net/http"

	"github.com/go-logr/logr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	componenttracing "k8s.io/component-base/tracing"
	"k8s.io/controller-manager/pkg/clientbuilder"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
)

// ServiceAccountName returns the name of the ServiceAccount of the controller name.
func ServiceAccountName(name string) string {
	return name + "-controller"
}

// newClientBuilder returns the builder of the clients of the controllers, with the token of each one or baseConfig.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: createClientBuilders
func newClientBuilder(
	opts options.CompletedOptions,
	baseConfig *rest.Config,
	managerClientset kubernetes.Interface,
) clientbuilder.ControllerClientBuilder {
	if !opts.UseServiceAccountCredentials {
		return clientbuilder.SimpleControllerClientBuilder{ClientConfig: baseConfig}
	}

	return clientbuilder.NewDynamicClientBuilder(
		rest.AnonymousClientConfig(baseConfig),
		managerClientset.CoreV1(),
		opts.ServiceAccountNamespace,
	)
}

// withRateLimit sets the rate limit of clientConfig: one token bucket for all the requests of its clients.
func withRateLimit(clientConfig *rest.Config, limits config.ClientConfiguration) *rest.Config {
	clientConfig.QPS = limits.QPS
	clientConfig.Burst = limits.Burst
	clientConfig.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(limits.QPS, limits.Burst)

	return clientConfig
}

// controllerClients are the clients of one controller, with its credentials, its rate limit and its user agent.
type controllerClients struct {
	// config is the configuration of the clients.
	config *rest.Config
	// httpClient is the HTTP client of the clients.
	httpClient *http.Client
	// apiReader reads the API server, not the cache.
	apiReader client.Reader
	// clientset is the typed client of the controller.
	clientset kubernetes.Interface
}

// newControllerClients returns the clients of the controller name, on the shared parts, with the rate limit of limits.
func newControllerClients(
	shared sharedClients,
	name string,
	limits config.ClientConfiguration,
) (*controllerClients, error) {
	controllerConfig, err := shared.builder.Config(ServiceAccountName(name))
	if err != nil {
		return nil, fmt.Errorf("failed to get the client configuration: %w", err)
	}

	withRateLimit(controllerConfig, limits)
	controllerConfig.Wrap(componenttracing.WrapperFor(shared.tracerProvider))

	httpClient, err := rest.HTTPClientFor(controllerConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create the HTTP client: %w", err)
	}

	apiReader, err := client.New(controllerConfig, client.Options{
		HTTPClient: httpClient,
		Scheme:     shared.scheme,
		Mapper:     shared.mapper,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client: %w", err)
	}

	clientset, err := kubernetes.NewForConfigAndClient(controllerConfig, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset: %w", err)
	}

	return &controllerClients{
		config:     controllerConfig,
		httpClient: httpClient,
		apiReader:  apiReader,
		clientset:  clientset,
	}, nil
}

// controllerManager is the manager as one controller sees it: the shared cache, its clients, its Events and its logger.
type controllerManager struct {
	ctrl.Manager

	// clients are the clients of the controller.
	clients *controllerClients
	// events writes the Events of the controller with its own client, or is nil for a controller with no Events.
	events record.EventRecorderLogger
	// client reads the shared cache, and writes with the client of the controller and its field manager.
	client client.Client
	// logger is the logger of the controller.
	logger logr.Logger
	// concurrentReconciles is the number of passes that each reconciler of the controller runs at the same time.
	concurrentReconciles int
}

// newControllerManager returns mgr as the controller of clients, of the recorder events and of settings sees it.
func newControllerManager(
	mgr ctrl.Manager,
	clients *controllerClients,
	events record.EventRecorderLogger,
	settings controllerSettings,
	logger logr.Logger,
) (*controllerManager, error) {
	cachedClient, err := client.New(clients.config, client.Options{
		HTTPClient: clients.httpClient,
		Scheme:     mgr.GetScheme(),
		Mapper:     mgr.GetRESTMapper(),
		Cache:      &client.CacheOptions{Reader: mgr.GetCache()},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client: %w", err)
	}

	return &controllerManager{
		Manager:              mgr,
		clients:              clients,
		events:               events,
		client:               client.WithFieldOwner(cachedClient, settings.fieldManager),
		logger:               logger,
		concurrentReconciles: settings.concurrentReconciles,
	}, nil
}

// GetClient returns the client of the controller, which reads the shared cache.
func (m *controllerManager) GetClient() client.Client {
	return m.client
}

// GetEventRecorder returns the recorder of the controller, never the one of the manager, or nil with no Events.
func (m *controllerManager) GetEventRecorder(string) recorder.EventRecorder {
	if m.events == nil {
		return nil
	}

	return record.NewEventRecorderAdapter(m.events)
}

// GetEventRecorderFor returns the core/v1 recorder of the controller, never the one of the manager, or nil.
func (m *controllerManager) GetEventRecorderFor(string) record.EventRecorder {
	return m.events
}

// GetAPIReader returns the client of the controller that reads the API server.
func (m *controllerManager) GetAPIReader() client.Reader {
	return m.clients.apiReader
}

// GetConfig returns the configuration of the clients of the controller.
func (m *controllerManager) GetConfig() *rest.Config {
	return m.clients.config
}

// GetHTTPClient returns the HTTP client of the controller.
func (m *controllerManager) GetHTTPClient() *http.Client {
	return m.clients.httpClient
}

// GetLogger returns the logger of the controller.
func (m *controllerManager) GetLogger() logr.Logger {
	return m.logger
}

// GetControllerOptions returns the options of the reconcilers of the controller: its logger and its concurrency.
func (m *controllerManager) GetControllerOptions() ctrlconfig.Controller {
	controllerOptions := m.Manager.GetControllerOptions()
	controllerOptions.MaxConcurrentReconciles = m.concurrentReconciles
	controllerOptions.Logger = m.logger

	return controllerOptions
}
