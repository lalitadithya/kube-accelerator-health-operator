package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	componenttracing "k8s.io/component-base/tracing"
	"k8s.io/controller-manager/pkg/clientbuilder"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	drainercontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentcontroller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodeconditions"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	quarantinecontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/controller"
	remediationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ttl"
)

// gracefulShutdownTimeout is the longest wait for the reconciles in flight at shutdown.
const gracefulShutdownTimeout = 20 * time.Second

// serviceName is the name of the process in its logs and its traces.
const serviceName = "controller-manager"

// Config is the configuration of the controller-manager: its controllers and its manager.
type Config struct {
	// Options are the options of the process.
	Options options.CompletedOptions

	// Controllers are the controllers that run, in the order of the pipeline.
	Controllers []*RunningController

	// Manager runs the controllers, the shared cache, the endpoints and the leader election.
	Manager ctrl.Manager

	// TracerProvider records the spans of the passes and of their API calls in a sampled trace.
	TracerProvider componenttracing.TracerProvider
}

// RunningController is a controller of the process, with the manager as the controller sees it.
type RunningController struct {
	// Name is the name of the controller.
	Name string

	// Controller is the controller that its constructor returns.
	Controller *Controller

	// Manager is the manager as the controller sees it: the shared cache, and the clients of the controller.
	Manager ctrl.Manager
}

// completedConfig is the Config after Complete.
type completedConfig struct {
	// Options are the options of the process.
	Options options.CompletedOptions

	// Controllers are the controllers that run, in the order of the pipeline.
	Controllers []*RunningController

	// Manager runs the controllers, the shared cache, the endpoints and the leader election.
	Manager ctrl.Manager

	// TracerProvider records the spans of the passes and of their API calls in a sampled trace.
	TracerProvider componenttracing.TracerProvider
}

// CompletedConfig is the Config after Complete.
type CompletedConfig struct {
	// Only this package can create the private pointer, so a CompletedConfig comes from Complete.
	*completedConfig
}

// Complete fills in the fields that have no value.
func (c *Config) Complete() CompletedConfig {
	return CompletedConfig{&completedConfig{
		Options:        c.Options,
		Controllers:    c.Controllers,
		Manager:        c.Manager,
		TracerProvider: c.TracerProvider,
	}}
}

// controllerSettings are the settings of the client and of the reconcilers of one controller.
type controllerSettings struct {
	// client is the rate limit of the client of the controller.
	client config.ClientConfiguration
	// concurrentReconciles is the number of passes that each reconciler of the controller runs at the same time.
	concurrentReconciles int
	// fieldManager is the field manager of the writes of the controller.
	fieldManager string
}

// settingsOf returns the settings of the controller name in cfg.
func settingsOf(name string, cfg config.ControllerManagerConfiguration) (controllerSettings, error) {
	switch name {
	case options.Quarantine:
		return controllerSettings{cfg.Quarantine.Client, 1, quarantinecontroller.Name}, nil
	case options.Drainer:
		return controllerSettings{cfg.Drainer.Client, cfg.Drainer.ConcurrentReconciles, drainercontroller.Name}, nil
	case options.Remediation:
		return controllerSettings{cfg.Remediation.Client, cfg.Remediation.ConcurrentReconciles,
			remediationcontroller.Name}, nil
	case options.Lifecycle:
		return controllerSettings{cfg.Lifecycle.Client, 1, options.Lifecycle}, nil
	case options.TTL:
		return controllerSettings{cfg.TTL.Client, cfg.TTL.ConcurrentReconciles, ttl.Name}, nil
	case options.NodeConditions:
		return controllerSettings{cfg.NodeConditions.Client, cfg.NodeConditions.ConcurrentReconciles,
			nodeconditions.Name}, nil
	case options.Incident:
		return controllerSettings{cfg.Incident.Client, cfg.Incident.ConcurrentReconciles, incidentcontroller.Name},
			nil
	default:
		return controllerSettings{}, fmt.Errorf("no controller %q", name)
	}
}

// NewConfig creates the controllers and the manager of the process, but runs none of them.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: CreateControllerContext
func NewConfig(ctx context.Context, opts options.CompletedOptions, logger logr.Logger) (*Config, error) {
	var componentConfig config.ControllerManagerConfiguration
	if err := opts.ApplyTo(&componentConfig); err != nil {
		return nil, err
	}

	base, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return nil, err
	}

	tracerProvider, err := tracing.NewProvider(ctx, opts.Tracing, "accelerator-health-"+serviceName,
		tracing.ChildSampler())
	if err != nil {
		return nil, err
	}

	otel.SetTracerProvider(tracerProvider)

	scheme := kubeclient.NewScheme(opts.IncidentsFromAPIServer)

	manager, err := newManagerClients(base, opts, scheme, tracerProvider)
	if err != nil {
		return nil, err
	}

	policies, kinds, err := readInputs(ctx, manager.reader, componentConfig)
	if err != nil {
		return nil, err
	}

	shared := sharedClients{builder: newClientBuilder(opts, base, manager.clientset), tracerProvider: tracerProvider,
		scheme: scheme, mapper: manager.mapper}

	controllers, clients, err := newControllers(ctx, opts, componentConfig, shared, policies, kinds, logger)
	if err != nil {
		return nil, err
	}

	mgr, err := newManager(manager.config, shared.scheme, shared.mapper, opts, healthcache.Options(policies), logger)
	if err != nil {
		return nil, err
	}

	if err := healthcache.Setup(ctx, mgr.GetCache(), kinds); err != nil {
		return nil, err
	}

	running, err := runningControllers(mgr, opts, componentConfig, controllers, clients, logger)
	if err != nil {
		return nil, err
	}

	return &Config{Options: opts, Controllers: running, Manager: mgr, TracerProvider: tracerProvider}, nil
}

// readInputs reads the PipelinePolicies with reader and the device kinds of cfg once, for the cache and controllers.
func readInputs(ctx context.Context, reader client.Reader,
	cfg config.ControllerManagerConfiguration) (*pipelinepolicy.Policies, devices.Kinds, error) {
	policies, err := pipelinepolicy.Load(ctx, reader)
	if err != nil {
		return nil, nil, err
	}

	kinds, err := devices.Load(cfg.Drainer.DeviceConfig)
	if err != nil {
		return nil, nil, err
	}

	return policies, kinds, nil
}

// managerClients are the clients of the manager: the cache, the PipelinePolicies, the leader election and the tokens.
type managerClients struct {
	// config is the configuration of the client of the manager.
	config *rest.Config
	// mapper is the REST mapper of the manager and of the controllers.
	mapper meta.RESTMapper
	// clientset is the typed client of the manager.
	clientset kubernetes.Interface
	// reader reads the PipelinePolicies from the API server once, when the process starts.
	reader client.Reader
}

// newManagerClients returns the clients of the manager, with the credentials of base and --kube-api-qps.
func newManagerClients(base *rest.Config, opts options.CompletedOptions, scheme *runtime.Scheme,
	tracerProvider componenttracing.TracerProvider) (*managerClients, error) {
	cfg := withRateLimit(rest.AddUserAgent(rest.CopyConfig(base), serviceName),
		config.ClientConfiguration{QPS: opts.KubeAPIQPS, Burst: opts.KubeAPIBurst})
	cfg.Wrap(componenttracing.WrapperFor(tracerProvider))

	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create the HTTP client of the manager: %w", err)
	}

	mapper, err := apiutil.NewDynamicRESTMapper(cfg, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create the REST mapper: %w", err)
	}

	clientset, err := kubernetes.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset of the manager: %w", err)
	}

	reader, err := client.New(cfg, client.Options{HTTPClient: httpClient, Scheme: scheme, Mapper: mapper})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the manager: %w", err)
	}

	return &managerClients{config: cfg, mapper: mapper, clientset: clientset, reader: reader}, nil
}

// sharedClients are what the clients of all the controllers share.
type sharedClients struct {
	// builder gives the configuration of the client of each controller.
	builder clientbuilder.ControllerClientBuilder
	// tracerProvider records the spans of the API calls.
	tracerProvider componenttracing.TracerProvider
	// scheme is the scheme of the clients.
	scheme *runtime.Scheme
	// mapper is the REST mapper of the clients.
	mapper meta.RESTMapper
}

// newControllers creates the clients of each enabled controller, and the controller with policies and kinds.
func newControllers(ctx context.Context, opts options.CompletedOptions, cfg config.ControllerManagerConfiguration,
	shared sharedClients, policies *pipelinepolicy.Policies, kinds devices.Kinds,
	logger logr.Logger) (map[string]*Controller, map[string]*controllerClients, error) {
	controllers := map[string]*Controller{}
	clients := map[string]*controllerClients{}

	for _, name := range opts.EnabledControllers() {
		settings, err := settingsOf(name, cfg)
		if err != nil {
			return nil, nil, err
		}

		if clients[name], err = newControllerClients(shared.builder, name, settings.client, shared.tracerProvider,
			shared.scheme, shared.mapper); err != nil {
			return nil, nil, err
		}

		constructor := NewControllerDescriptors()[name]
		if controllers[name], err = constructor(klog.NewContext(ctx, controllerLogger(logger, name)),
			ControllerContext{Options: opts, ComponentConfig: cfg, RESTConfig: clients[name].config,
				Scheme: shared.scheme, Clientset: clients[name].clientset, Policies: policies,
				DeviceKinds: kinds, NodeKeys: healthcache.NodeKeys(policies),
				PodLabelKeys: healthcache.PodLabelKeys(policies)}); err != nil {
			return nil, nil, err
		}
	}

	return controllers, clients, nil
}

// runningControllers returns the enabled controllers in the order of the pipeline, each with its manager.
func runningControllers(mgr ctrl.Manager, opts options.CompletedOptions, cfg config.ControllerManagerConfiguration,
	controllers map[string]*Controller, clients map[string]*controllerClients,
	logger logr.Logger) ([]*RunningController, error) {
	var running []*RunningController

	for _, name := range opts.EnabledControllers() {
		settings, err := settingsOf(name, cfg)
		if err != nil {
			return nil, err
		}

		controllerMgr, err := newControllerManager(mgr, clients[name], settings.fieldManager,
			controllerLogger(logger, name), settings.concurrentReconciles)
		if err != nil {
			return nil, err
		}

		running = append(running, &RunningController{Name: name, Controller: controllers[name],
			Manager: controllerMgr})
	}

	return running, nil
}

// controllerLogger returns the logger of the controller name: logger with the module of the controller.
func controllerLogger(logger logr.Logger, name string) logr.Logger {
	return logger.WithValues("module", name)
}

// newManager creates the manager with the shared cache, the health checks and one leader election.
func newManager(restConfig *rest.Config, scheme *runtime.Scheme, mapper meta.RESTMapper,
	opts options.CompletedOptions, cacheOptions cache.Options, logger logr.Logger) (ctrl.Manager, error) {
	leaderElection := opts.LeaderElection
	shutdownTimeout := gracefulShutdownTimeout

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme: scheme,
		MapperProvider: func(*rest.Config, *http.Client) (meta.RESTMapper, error) {
			return mapper, nil
		},
		Cache:                         cacheOptions,
		Logger:                        logger.WithValues("module", serviceName),
		Metrics:                       metricsOptions(opts),
		HealthProbeBindAddress:        opts.HealthProbeBindAddress,
		LeaderElection:                leaderElection.LeaderElect,
		LeaderElectionResourceLock:    leaderElection.ResourceLock,
		LeaderElectionID:              leaderElection.ResourceName,
		LeaderElectionNamespace:       leaderElection.ResourceNamespace,
		LeaseDuration:                 &leaderElection.LeaseDuration.Duration,
		RenewDeadline:                 &leaderElection.RenewDeadline.Duration,
		RetryPeriod:                   &leaderElection.RetryPeriod.Duration,
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       &shutdownTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the manager: %w", err)
	}

	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return nil, fmt.Errorf("failed to add the health check: %w", err)
	}

	if err := mgr.AddReadyzCheck("informers", informersSynced(mgr.GetCache())); err != nil {
		return nil, fmt.Errorf("failed to add the readiness check: %w", err)
	}

	return mgr, nil
}

// metricsOptions returns the options of the metrics endpoint, which checks each request when it is secure.
func metricsOptions(opts options.CompletedOptions) metricsserver.Options {
	metricsOptions := metricsserver.Options{BindAddress: opts.MetricsBindAddress, SecureServing: opts.MetricsSecure}
	if opts.MetricsSecure {
		metricsOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	return metricsOptions
}

// informersSynced is a readiness check that passes when the informers of c hold the objects of the API server.
func informersSynced(c cache.Cache) healthz.Checker {
	return func(req *http.Request) error {
		ctx, cancel := context.WithTimeout(req.Context(), time.Second)
		defer cancel()

		if !c.WaitForCacheSync(ctx) {
			return errors.New("the informers have not synced")
		}

		return nil
	}
}

// restConfig returns the configuration of kubeconfig, or the in-cluster one, and never the default kubeconfig.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig == "" {
		config, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to load the in-cluster configuration; set --kubeconfig outside a cluster: %w", err)
		}

		return config, nil
	}

	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to load kubeconfig %s: %w", kubeconfig, err)
	}

	return config, nil
}
