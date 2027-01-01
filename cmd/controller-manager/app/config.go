package app

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	componenttracing "k8s.io/component-base/tracing"
	tracingapi "k8s.io/component-base/tracing/api/v1"
	"k8s.io/controller-manager/pkg/clientbuilder"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/events"
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	newnodecontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/newnode/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// settingsOf returns the settings of each controller in opts, by the name that --controllers takes.
func settingsOf(opts options.CompletedOptions) map[string]controllerSettings {
	return map[string]controllerSettings{
		sharedtypes.QuarantineController: {
			client:               opts.Quarantine.Client,
			concurrentReconciles: opts.Quarantine.ConcurrentReconciles,
			fieldManager:         sharedtypes.QuarantineController,
		},
		sharedtypes.DrainerController: {
			client:               opts.Drainer.Client,
			concurrentReconciles: opts.Drainer.ConcurrentReconciles,
			fieldManager:         sharedtypes.DrainerController,
		},
		sharedtypes.LogCollectorController: {
			client:               opts.LogCollector.Client,
			concurrentReconciles: opts.LogCollector.ConcurrentReconciles,
			fieldManager:         sharedtypes.LogCollectorController,
		},
		sharedtypes.RemediationController: {
			client:               opts.Remediation.Client,
			concurrentReconciles: opts.Remediation.ConcurrentReconciles,
			fieldManager:         sharedtypes.RemediationController,
		},
		sharedtypes.ValidationController: {
			client:               opts.Validation.Client,
			concurrentReconciles: opts.Validation.ConcurrentReconciles,
			fieldManager:         sharedtypes.ValidationController,
		},
		sharedtypes.NewNodeController: {
			client:               opts.NewNode.Client,
			concurrentReconciles: 1,
			fieldManager:         sharedtypes.NewNodeController,
		},
		sharedtypes.NewNodeGateController: {
			client:               opts.NewNodeGate.Client,
			concurrentReconciles: opts.NewNodeGate.ConcurrentReconciles,
			fieldManager:         sharedtypes.NewNodeGateController,
		},
		sharedtypes.PreflightController: {
			client:               opts.Preflight.Client,
			concurrentReconciles: opts.Preflight.ConcurrentReconciles,
			fieldManager:         sharedtypes.PreflightController,
		},
		sharedtypes.IncidentController: {
			client:               opts.Incident.Client,
			concurrentReconciles: opts.Incident.ConcurrentReconciles,
			fieldManager:         sharedtypes.IncidentController,
		},
		sharedtypes.IncidentReportController: {
			client:               opts.IncidentReport.Client,
			concurrentReconciles: opts.IncidentReport.ConcurrentReconciles,
			fieldManager:         sharedtypes.IncidentReportController,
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

	scheme := kubeclient.NewScheme(opts.IncidentsFromAPIServer())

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

	validationTests, err := prepareTests(ctx, tests, managerClients.mapper, policies)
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

	informers, err := setupCache(ctx, mgr.GetCache(), kinds, newNodeRules, criteria)
	if err != nil {
		return nil, fmt.Errorf("failed to set up the cache: %w", err)
	}

	shared := sharedClients{
		builder: clientbuilder.NewDynamicClientBuilder(
			rest.AnonymousClientConfig(baseConfig),
			managerClients.clientset.CoreV1(),
			opts.ServiceAccountNamespace,
		),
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
		Informers:            informers,
		TracerProvider:       tracerProvider,
		ClientTracerProvider: clientTracerProvider,
	}, nil
}

// prepareTests prepares the ValidationTests with mapper, and checks that the controller can run each revalidation test.
func prepareTests(
	ctx context.Context,
	tests map[string]*incidentv1alpha1.ValidationTest,
	mapper meta.RESTMapper,
	policies *pipelinepolicy.Policies,
) (*validationtests.Tests, error) {
	validationTests, err := validationtests.NewTests(ctx, tests, mapper)
	if err != nil {
		return nil, fmt.Errorf("failed to read the templates: %w", err)
	}

	if err := pipelinepolicy.CheckRunnable(policies, validationTests); err != nil {
		return nil, fmt.Errorf("failed to check the tests of the PipelinePolicies: %w", err)
	}

	return validationTests, nil
}

// newTracerProviders returns the tracer providers of the reconciles and of the API calls, on one exporter of config.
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
		tracing.ReconcileSampler(config, newnodecontroller.BatchSpanName),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the tracer provider of the reconciles: %w", err)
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

// setupCache adds the field indexes, the informers and the lock cleanup, and returns the objects of the informers.
func setupCache(
	ctx context.Context,
	cache ctrlcache.Cache,
	kinds incidentv1alpha1.DeviceKinds,
	newNodeRules []lifecyclepolicy.Rule,
	criteria *readiness.Criteria,
) ([]client.Object, error) {
	informers, err := healthcache.Setup(ctx, cache, kinds)
	if err != nil {
		return nil, fmt.Errorf("failed to add the field indexes: %w", err)
	}

	sliceInformers, err := healthcache.SetupResourceSliceIndex(ctx, cache, newNodeRules, criteria)
	if err != nil {
		return nil, fmt.Errorf("failed to add the index of the ResourceSlices: %w", err)
	}

	if err := incidentlock.ForgetOnDelete(ctx, cache); err != nil {
		return nil, fmt.Errorf("failed to add the cleanup of the Incident lock: %w", err)
	}

	return append(informers, sliceInformers...), nil
}

// waitForInformers waits for the sync of each informer, and fails with the kinds that did not sync in timeout.
func waitForInformers(
	ctx context.Context,
	cache ctrlcache.Cache,
	scheme *runtime.Scheme,
	informers []client.Object,
	timeout time.Duration,
) error {
	syncCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var unsynced []string

	for _, object := range informers {
		informer, err := cache.GetInformer(syncCtx, object, ctrlcache.BlockUntilSynced(false))
		if err != nil {
			return fmt.Errorf("failed to get the informer of %T: %w", object, err)
		}

		if toolscache.WaitForCacheSync(syncCtx.Done(), informer.HasSynced) {
			continue
		}

		gvk, err := apiutil.GVKForObject(object, scheme)
		if err != nil {
			return fmt.Errorf("failed to find the kind of %T: %w", object, err)
		}

		unsynced = append(unsynced, gvk.String())
	}

	if ctx.Err() != nil {
		return fmt.Errorf("failed to wait for the informers: %w", ctx.Err())
	}

	if len(unsynced) > 0 {
		return fmt.Errorf(
			"the informers of %s did not sync in %s (--cache-sync-timeout): %w",
			strings.Join(unsynced, ", "),
			timeout,
			sharederrors.ErrTimeout,
		)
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

	if opts.IncidentsFromAPIServer() {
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

		setup, err := descriptors[name](controllerCtx, controllerContext)
		if err != nil {
			return nil, fmt.Errorf("failed to create controller %s: %w", name, err)
		}

		var stopEvents func()

		controllerMgr.events, stopEvents = events.NewRecorder(
			controllerCtx,
			controllerMgr.clientset,
			shared.scheme,
			ServiceAccountName(name),
		)

		running = append(running, &RunningController{
			Name:       name,
			Setup:      setup,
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
		Controller:                    ctrlconfig.Controller{CacheSyncTimeout: opts.CacheSyncTimeout},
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
			return fmt.Errorf("the informers have not synced: %w", sharederrors.ErrNotReady)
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
