package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	componenttracing "k8s.io/component-base/tracing"
	tracingapi "k8s.io/component-base/tracing/api/v1"
	"k8s.io/controller-manager/pkg/clientbuilder"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	drainercontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/gang"
	incidentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/controller"
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentevent"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	logcollectorcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/newnode"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	quarantinecontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	remediationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// gracefulShutdownTimeout is the longest wait for the reconciles in flight at shutdown.
const gracefulShutdownTimeout = 20 * time.Second

// serviceName is the name of the process in its logs and its traces.
const serviceName = "controller-manager"

// Config is the configuration of the controller-manager: its controllers and its manager.
type Config struct {
	// Controllers are the controllers that run, in the order of the pipeline.
	Controllers []*RunningController

	// Manager runs the controllers, the shared cache, the endpoints and the leader election.
	Manager ctrl.Manager

	// TracerProvider records the spans of the passes, and starts the traces of the batches of new nodes.
	TracerProvider componenttracing.TracerProvider

	// ClientTracerProvider records the spans of the API calls in a sampled trace.
	ClientTracerProvider componenttracing.TracerProvider
}

// RunningController is a controller of the process, with the manager as the controller sees it.
type RunningController struct {
	// Name is the name of the controller.
	Name string

	// Controller is the controller that its constructor returns.
	Controller *Controller

	// Manager is the manager as the controller sees it: the shared cache, and the clients of the controller.
	Manager ctrl.Manager

	// StopEvents stops the recorder of the Events of the controller after the manager, or is nil with no Events.
	StopEvents func()
}

// controllerSettings are the settings of the client and of the reconcilers of one controller.
type controllerSettings struct {
	// client is the rate limit of the client of the controller.
	client config.ClientConfiguration
	// concurrentReconciles is the number of passes that each reconciler of the controller runs at the same time.
	concurrentReconciles int
	// fieldManager is the field manager of the writes of the controller.
	fieldManager string
	// normalEventQPS is the most `Normal` Events that the controller writes each second, or 0 for none.
	normalEventQPS float32
}

// settingsOf returns the settings of each controller in opts, by the name that --controllers takes.
func settingsOf(opts options.CompletedOptions) map[string]controllerSettings {
	return map[string]controllerSettings{
		options.Quarantine: {
			client:               opts.Quarantine.Client,
			concurrentReconciles: opts.Quarantine.ConcurrentReconciles,
			fieldManager:         quarantinecontroller.Name,
			normalEventQPS:       opts.Quarantine.NormalEventQPS,
		},
		options.Drainer: {
			client:               opts.Drainer.Client,
			concurrentReconciles: opts.Drainer.ConcurrentReconciles,
			fieldManager:         drainercontroller.Name,
			normalEventQPS:       opts.Drainer.NormalEventQPS,
		},
		options.LogCollector: {
			client:               opts.LogCollector.Client,
			concurrentReconciles: opts.LogCollector.ConcurrentReconciles,
			fieldManager:         logcollectorcontroller.Name,
			normalEventQPS:       opts.LogCollector.NormalEventQPS,
		},
		options.Remediation: {
			client:               opts.Remediation.Client,
			concurrentReconciles: opts.Remediation.ConcurrentReconciles,
			fieldManager:         remediationcontroller.Name,
			normalEventQPS:       opts.Remediation.NormalEventQPS,
		},
		options.Validation: {
			client:               opts.Validation.Client,
			concurrentReconciles: opts.Validation.ConcurrentReconciles,
			fieldManager:         validation.Name,
		},
		options.NewNode: {
			client:               opts.NewNode.Client,
			concurrentReconciles: 1,
			fieldManager:         newnode.Name,
		},
		options.NewNodeGate: {
			client:               opts.NewNodeGate.Client,
			concurrentReconciles: opts.NewNodeGate.ConcurrentReconciles,
			fieldManager:         newnode.GateName,
		},
		options.Preflight: {
			client:               opts.Preflight.Client,
			concurrentReconciles: opts.Preflight.ConcurrentReconciles,
			fieldManager:         gang.Name,
		},
		options.Incident: {
			client:               opts.Incident.Client,
			concurrentReconciles: opts.Incident.ConcurrentReconciles,
			fieldManager:         incidentcontroller.Name,
		},
	}
}

// NewConfig creates the controllers and the manager of the process, but runs none of them.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: CreateControllerContext
func NewConfig(ctx context.Context, opts options.CompletedOptions, logger logr.Logger) (*Config, error) {
	baseConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to configure the clients: %w", err)
	}

	tracerProvider, clientTracerProvider, err := newTracerProviders(ctx, opts.Tracing)
	if err != nil {
		return nil, fmt.Errorf("failed to create the tracer providers: %w", err)
	}

	otel.SetTracerProvider(tracerProvider)

	scheme := kubeclient.NewScheme(opts.IncidentsFromAPIServer)

	managerClients, err := newManagerClients(baseConfig, opts, scheme, clientTracerProvider)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clients of the manager: %w", err)
	}

	policies, lifecyclePolicies, err := loadPolicies(ctx, managerClients.apiReader)
	if err != nil {
		return nil, fmt.Errorf("failed to load the policies: %w", err)
	}

	kinds, tests, criteria, err := loadFiles(ctx, opts, policies, lifecyclePolicies)
	if err != nil {
		return nil, fmt.Errorf("failed to load the configuration files: %w", err)
	}

	validationTests, err := validation.NewTests(ctx, tests, managerClients.mapper)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare the ValidationTests: %w", err)
	}

	newNodeRules := lifecyclepolicy.Rules(lifecyclePolicies, incidentv1alpha1.LifecycleTriggerNewNode)
	cacheOptions := healthcache.Options(policies, newNodeRules, criteria, kinds)
	healthcache.AddTestObjects(&cacheOptions, opts.Validation.TestNamespace, validationTests.RunnerKinds())

	mgr, err := newManager(managerClients.config, scheme, managerClients.mapper, opts, cacheOptions, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to set up the manager: %w", err)
	}

	if err := setupCache(ctx, mgr.GetCache(), kinds, newNodeRules, criteria); err != nil {
		return nil, fmt.Errorf("failed to set up the cache: %w", err)
	}

	shared := sharedClients{
		builder:        newClientBuilder(opts, baseConfig, managerClients.clientset),
		tracerProvider: clientTracerProvider,
		scheme:         scheme,
		mapper:         managerClients.mapper,
		route:          managerClients.route,
	}

	controllerContext := ControllerContext{
		Options:           opts,
		Policies:          policies,
		LifecyclePolicies: lifecyclePolicies,
		DeviceKinds:       kinds,
		Tests:             tests,
		ValidationTests:   validationTests,
		ReadinessCriteria: criteria,
	}

	controllers, err := newControllers(ctx, mgr, shared, controllerContext, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to create the controllers: %w", err)
	}

	return &Config{
		Controllers:          controllers,
		Manager:              mgr,
		TracerProvider:       tracerProvider,
		ClientTracerProvider: clientTracerProvider,
	}, nil
}

// newTracerProviders returns the tracer providers of the passes and of the API calls, on one exporter of config.
func newTracerProviders(
	ctx context.Context,
	config *tracingapi.TracingConfiguration,
) (componenttracing.TracerProvider, componenttracing.TracerProvider, error) {
	exporter, err := tracing.NewExporter(ctx, config)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the exporter of the spans: %w", err)
	}

	tracerProvider, err := tracing.NewProvider(
		ctx,
		exporter,
		"accelerator-health-"+serviceName,
		tracing.PassSampler(config, newnode.BatchSpanName),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the tracer provider of the passes: %w", err)
	}

	clientTracerProvider, err := tracing.NewProvider(
		ctx,
		tracing.Shared(exporter),
		"accelerator-health-"+serviceName,
		tracing.ChildSampler(),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the tracer provider of the API calls: %w", err)
	}

	return tracerProvider, clientTracerProvider, nil
}

// setupCache adds the field indexes, the informers that kinds, the NewNode rules and the criteria need, and the wakes.
func setupCache(
	ctx context.Context,
	cache ctrlcache.Cache,
	kinds incidentv1alpha1.DeviceKinds,
	newNodeRules []lifecyclepolicy.Rule,
	criteria *readiness.Criteria,
) error {
	if err := healthcache.Setup(ctx, cache, kinds); err != nil {
		return fmt.Errorf("failed to add the field indexes: %w", err)
	}

	if err := healthcache.SetupResourceSliceIndex(ctx, cache, newNodeRules, criteria); err != nil {
		return fmt.Errorf("failed to add the index of the ResourceSlices: %w", err)
	}

	if err := incidentlock.WakeOnCache(ctx, cache); err != nil {
		return fmt.Errorf("failed to add the wakes of the Incident lock: %w", err)
	}

	return nil
}

// loadPolicies reads the PipelinePolicies and the LifecyclePolicies with reader, once, at the start.
func loadPolicies(
	ctx context.Context,
	reader client.Reader,
) (*pipelinepolicy.Policies, *lifecyclepolicy.Policies, error) {
	policies, err := pipelinepolicy.Load(ctx, reader)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load the PipelinePolicies: %w", err)
	}

	lifecyclePolicies, err := lifecyclepolicy.Load(ctx, reader)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load the LifecyclePolicies: %w", err)
	}

	pipelinepolicy.InitStage(policies, pipelinepolicy.Quarantine)
	pipelinepolicy.InitStage(policies, pipelinepolicy.Drain)
	pipelinepolicy.InitStage(policies, pipelinepolicy.LogCollection)
	pipelinepolicy.InitStage(policies, pipelinepolicy.Remediation)
	pipelinepolicy.InitStage(policies, pipelinepolicy.Revalidation)
	lifecyclepolicy.InitTrigger(lifecyclePolicies, incidentv1alpha1.LifecycleTriggerNewNode)

	return policies, lifecyclePolicies, nil
}

// loadFiles reads the device kinds and the ValidationTests, and checks the tests that the rules of the policies name.
func loadFiles(
	ctx context.Context,
	opts options.CompletedOptions,
	policies *pipelinepolicy.Policies,
	lifecyclePolicies *lifecyclepolicy.Policies,
) (incidentv1alpha1.DeviceKinds, map[string]*incidentv1alpha1.ValidationTest, *readiness.Criteria, error) {
	kinds, err := devices.Load(opts.Drainer.DeviceConfig)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to load the device kinds: %w", err)
	}

	tests, err := validationtests.Load(ctx, opts.ValidationTestDirs)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to load the ValidationTests: %w", err)
	}

	if err := pipelinepolicy.CheckTests(policies, tests); err != nil {
		return nil, nil, nil, fmt.Errorf("failed to check the tests of the PipelinePolicies: %w", err)
	}

	if err := lifecyclepolicy.CheckTests(lifecyclePolicies, tests); err != nil {
		return nil, nil, nil, fmt.Errorf("failed to check the tests of the LifecyclePolicies: %w", err)
	}

	criteria, err := readiness.Load(opts.NewNode.ReadinessConfig)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to load the readiness criteria: %w", err)
	}

	return kinds, tests, criteria, nil
}

// managerClients are the clients of the manager: the cache, the PipelinePolicies, the leader election and the tokens.
type managerClients struct {
	// config is the configuration of the client of the manager.
	config *rest.Config
	// route sends the requests of the API group of the apiserver straight to it, or is nil for custom resources.
	route *kubeclient.APIGroupRoute
	// mapper is the REST mapper of the manager and of the controllers.
	mapper meta.RESTMapper
	// clientset is the typed client of the manager.
	clientset kubernetes.Interface
	// apiReader reads the PipelinePolicies from the API server once, when the process starts.
	apiReader client.Reader
}

// newManagerClients returns the clients of the manager: the credentials of baseConfig, --kube-api-qps, and the route.
func newManagerClients(
	baseConfig *rest.Config,
	opts options.CompletedOptions,
	scheme *runtime.Scheme,
	tracerProvider componenttracing.TracerProvider,
) (*managerClients, error) {
	limits := config.ClientConfiguration{QPS: opts.KubeAPIQPS, Burst: opts.KubeAPIBurst}
	managerConfig := withRateLimit(rest.AddUserAgent(rest.CopyConfig(baseConfig), serviceName), limits)
	managerConfig.Wrap(componenttracing.WrapperFor(tracerProvider))

	var route *kubeclient.APIGroupRoute

	if opts.IncidentsFromAPIServer {
		var err error

		route, err = kubeclient.NewAPIGroupRoute(opts.APIServerURL, opts.APIServerCAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to create the route to the apiserver: %w", err)
		}

		route.Apply(managerConfig)
	}

	httpClient, err := rest.HTTPClientFor(managerConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create the HTTP client: %w", err)
	}

	mapper, err := apiutil.NewDynamicRESTMapper(managerConfig, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create the REST mapper: %w", err)
	}

	clientset, err := kubernetes.NewForConfigAndClient(managerConfig, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset: %w", err)
	}

	apiReader, err := client.New(managerConfig, client.Options{
		HTTPClient: httpClient,
		Scheme:     scheme,
		Mapper:     mapper,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client: %w", err)
	}

	return &managerClients{
		config:    managerConfig,
		route:     route,
		mapper:    mapper,
		clientset: clientset,
		apiReader: apiReader,
	}, nil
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
	// route sends the requests of the API group of the apiserver straight to it, or is nil for custom resources.
	route *kubeclient.APIGroupRoute
}

// newControllers creates each controller of controllerContext.Options, in the order of the pipeline, with its clients.
func newControllers(
	ctx context.Context,
	mgr ctrl.Manager,
	shared sharedClients,
	controllerContext ControllerContext,
	logger logr.Logger,
) ([]*RunningController, error) {
	settingsByName := settingsOf(controllerContext.Options)
	descriptors := NewControllerDescriptors()

	var running []*RunningController

	for _, name := range controllerContext.Options.EnabledControllers() {
		controllerLog := controllerLogger(logger, name)
		controllerCtx := klog.NewContext(ctx, controllerLog)

		controllerMgr, err := newControllerManager(mgr, shared, name, settingsByName[name], controllerLog)
		if err != nil {
			return nil, fmt.Errorf("failed to create the manager of controller %s: %w", name, err)
		}

		controllerContext.Clientset = controllerMgr.clientset

		controller, err := descriptors[name](controllerCtx, controllerContext)
		if err != nil {
			return nil, fmt.Errorf("failed to create controller %s: %w", name, err)
		}

		var stopEvents func()

		if slices.Contains(options.EventControllers, name) {
			controllerMgr.events, stopEvents = incidentevent.NewRecorder(
				controllerCtx,
				controllerMgr.clientset,
				shared.scheme,
				ServiceAccountName(name),
				settingsByName[name].normalEventQPS,
			)
		}

		running = append(running, &RunningController{
			Name:       name,
			Controller: controller,
			Manager:    controllerMgr,
			StopEvents: stopEvents,
		})
	}

	return running, nil
}

// controllerLogger returns the logger of the controller name: logger with the module of the controller.
func controllerLogger(logger logr.Logger, name string) logr.Logger {
	return logger.WithValues("module", name)
}

// newManager creates the manager with the shared cache, the health checks and one leader election.
func newManager(
	managerConfig *rest.Config,
	scheme *runtime.Scheme,
	mapper meta.RESTMapper,
	opts options.CompletedOptions,
	cacheOptions ctrlcache.Options,
	logger logr.Logger,
) (ctrl.Manager, error) {
	leaderElection := opts.LeaderElection
	shutdownTimeout := gracefulShutdownTimeout

	mgr, err := ctrl.NewManager(managerConfig, ctrl.Options{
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
		return nil, fmt.Errorf("failed to create the controller-runtime manager: %w", err)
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
	serverOptions := metricsserver.Options{BindAddress: opts.MetricsBindAddress, SecureServing: opts.MetricsSecure}
	if opts.MetricsSecure {
		serverOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	return serverOptions
}

// informersSynced is a readiness check that passes when the informers of cache hold the objects of the API server.
func informersSynced(cache ctrlcache.Cache) healthz.Checker {
	return func(req *http.Request) error {
		ctx, cancel := context.WithTimeout(req.Context(), time.Second)
		defer cancel()

		if !cache.WaitForCacheSync(ctx) {
			return errors.New("the informers have not synced")
		}

		return nil
	}
}

// restConfig returns the configuration of kubeconfig, or the in-cluster one, and never the default kubeconfig.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig == "" {
		inClusterConfig, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to load the in-cluster configuration: %w", err)
		}

		return inClusterConfig, nil
	}

	fileConfig, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to load kubeconfig %s: %w", kubeconfig, err)
	}

	return fileConfig, nil
}
