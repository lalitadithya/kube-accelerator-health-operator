package app

import (
	"context"
	"fmt"
	"net/http"
	"os"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/healthz"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/rest"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/cli/globalflag"
	"k8s.io/component-base/logs"
	logsapi "k8s.io/component-base/logs/api/v1"
	"k8s.io/component-base/term"
	componentversion "k8s.io/component-base/version"
	"k8s.io/component-base/version/verflag"
	"k8s.io/klog/v2"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	aggregatedapiserver "github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/auditfile"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/authn"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/authz"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/ratelimit"
	incidentserver "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/server"
	incidentservice "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/service"
	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/memlimit"
	preflightwebhook "github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight/webhook"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// NewAPIServerCommand returns the command of the apiserver, with the default options.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: NewCommandStartWardleServer
func NewAPIServerCommand() *cobra.Command {
	runOptions := apiserveroptions.NewServerRunOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "apiserver",
		Long: `The apiserver is the front door of the accelerator health pipeline. It
serves the incident gRPC API for the reports of the agents, and the preflight
webhook of the LifecyclePolicies. It writes the incidents of each node to the
Incident of that node. With --mongodb-uri-file or --postgresql-uri-file, it
also serves the resources of --incidents-storage and --history-storage that
live in MongoDB or PostgreSQL, as an aggregated API server. PostgreSQL keeps
only the IncidentReports.`,

		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()

			fs := cmd.Flags()

			if err := runOptions.GenericServerRunOptions.ComponentGlobalsRegistry.Set(); err != nil {
				return fmt.Errorf("failed to set the versions and the feature gates: %w", err)
			}

			logfields.Set("module", Module, "version", productversion.Get())

			if err := logsapi.ValidateAndApply(runOptions.Logs, utilfeature.DefaultFeatureGate); err != nil {
				return fmt.Errorf("failed to apply the log options: %w", err)
			}

			cliflag.PrintFlags(fs)

			completedOptions, err := runOptions.Complete()
			if err != nil {
				return fmt.Errorf("failed to complete the options: %w", err)
			}

			if errs := completedOptions.Validate(); len(errs) != 0 {
				return utilerrors.NewAggregate(errs)
			}

			if err := Run(ctx, completedOptions); err != nil {
				return fmt.Errorf("failed to run the apiserver: %w", err)
			}

			return nil
		},
		Args: func(cmd *cobra.Command, args []string) error {
			for _, arg := range args {
				if len(arg) > 0 {
					return fmt.Errorf("%q does not take any arguments, got %q", cmd.CommandPath(), args)
				}
			}

			return nil
		},
	}
	cmd.SetContext(ctx)

	fs := cmd.Flags()
	namedFlagSets := runOptions.Flags()
	verflag.AddFlags(namedFlagSets.FlagSet("global"))
	globalflag.AddGlobalFlags(namedFlagSets.FlagSet("global"), cmd.Name(), logs.SkipLoggingConfigurationFlags())

	for _, f := range namedFlagSets.FlagSets {
		fs.AddFlagSet(f)
	}

	cols, _, _ := term.TerminalSize(cmd.OutOrStdout())
	cliflag.SetUsageAndHelpFunc(cmd, namedFlagSets, cols)

	cmd.AddCommand(newAuditDirCommand())

	return cmd
}

// Run runs the apiserver until ctx ends or a part of it fails, and returns nil after a clean shutdown.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.RunWardleServer
// NVSentinel: fault-quarantine/main.go: main
func Run(ctx context.Context, opts apiserveroptions.CompletedOptions) error {
	build := componentversion.Get()
	startValues := append(
		logfields.Unlogged(),
		"commit", build.GitCommit,
		"date", build.BuildDate,
		"goVersion", build.GoVersion,
	)
	klog.InfoS("Starting "+Module, startValues...)

	klog.InfoS("Golang settings",
		"GOGC", os.Getenv("GOGC"),
		"GOMAXPROCS", os.Getenv("GOMAXPROCS"),
		"GOTRACEBACK", os.Getenv("GOTRACEBACK"))

	ctrllog.SetLogger(klog.NewKlogr())
	memlimit.Start(ctx, memlimit.CgroupRoot, memlimit.Interval)

	config, err := NewConfig(ctx, opts)
	if err != nil {
		return fmt.Errorf("failed to create the configuration: %w", err)
	}

	servers, err := CreateServers(ctx, config.Complete())
	if err != nil {
		return fmt.Errorf("failed to create the servers: %w", err)
	}

	prepared, err := servers.PrepareRun()
	if err != nil {
		servers.API.GenericAPIServer.Destroy()

		return fmt.Errorf("failed to prepare the servers: %w", err)
	}

	if err := prepared.Run(ctx); err != nil {
		return fmt.Errorf("failed to serve the APIs: %w", err)
	}

	return nil
}

// CreateServers creates the aggregated API server with the preflight webhook, and then the gRPC server.
func CreateServers(ctx context.Context, config CompletedConfig) (*Servers, error) {
	apiServer, err := config.APIServer.New()
	if err != nil {
		return nil, fmt.Errorf("failed to create the aggregated API server: %w", err)
	}

	apiServer.GenericAPIServer.RegisterDestroyFunc(func() {
		if err := config.Tracer.Shutdown(context.Background()); err != nil {
			klog.ErrorS(err, "Failed to shut down the tracer provider of the incident service")
		}
	})

	if err := addPreflightWebhook(config, apiServer); err != nil {
		apiServer.GenericAPIServer.Destroy()

		return nil, fmt.Errorf("failed to add the preflight webhook: %w", err)
	}

	grpcServer, err := newIncidentServer(ctx, config, apiServer)
	if err != nil {
		apiServer.GenericAPIServer.Destroy()

		return nil, fmt.Errorf("failed to create the gRPC server of the incident service: %w", err)
	}

	logOptions := config.Options.Audit.LogOptions
	pruneAuditFiles := func(hook genericapiserver.PostStartHookContext) error {
		go auditfile.PruneEvery(hook, logOptions.Path, logOptions.MaxAge, auditPrunePeriod)

		return nil
	}

	if err := apiServer.GenericAPIServer.AddPostStartHook(auditPruneHook, pruneAuditFiles); err != nil {
		apiServer.GenericAPIServer.Destroy()

		return nil, fmt.Errorf("failed to add the hook %s: %w", auditPruneHook, err)
	}

	return &Servers{API: apiServer, GRPC: grpcServer}, nil
}

// addPreflightWebhook serves the preflight webhook, and writes its entry in a hook: a failed write stops the apiserver.
func addPreflightWebhook(config CompletedConfig, apiServer *aggregatedapiserver.Server) error {
	apiServer.GenericAPIServer.Handler.NonGoRestfulMux.Handle(preflightwebhook.Path, config.Preflight.Handler())

	configuration := config.Preflight.Configuration()
	if configuration == nil {
		return nil
	}

	writeEntry := func(hook genericapiserver.PostStartHookContext) error {
		return preflightwebhook.ApplyConfiguration(hook, config.Client, configuration)
	}

	if err := apiServer.GenericAPIServer.AddPostStartHook(preflightHook, writeEntry); err != nil {
		return fmt.Errorf("failed to add the hook %s: %w", preflightHook, err)
	}

	return nil
}

// errNoNodeList is the error of nodeCacheCheck before the first list of the Node cache.
var errNoNodeList = fmt.Errorf("the cache of the Nodes has no first list yet: %w", sharederrors.ErrNotReady)

// startNodeCache starts the Node cache until the destroy of apiServer, and makes /readyz wait for its first list.
func startNodeCache(ctx context.Context, nodes ctrlcache.Cache, apiServer *aggregatedapiserver.Server) error {
	informer, err := nodes.GetInformer(ctx, healthcache.NodeMetadata())
	if err != nil {
		return fmt.Errorf("failed to add the informer of the Nodes: %w", err)
	}

	cacheCtx, stopCache := context.WithCancel(context.WithoutCancel(ctx))
	apiServer.GenericAPIServer.RegisterDestroyFunc(stopCache)

	go func() {
		if err := nodes.Start(cacheCtx); err != nil {
			klog.ErrorS(err, "Failed to start the cache of the Nodes")
		}
	}()

	listCheck := healthz.NamedCheck(nodeCacheCheck, func(*http.Request) error {
		if !informer.HasSynced() {
			return errNoNodeList
		}

		return nil
	})

	if err := apiServer.GenericAPIServer.AddReadyzChecks(listCheck); err != nil {
		return fmt.Errorf("failed to add the check %s: %w", nodeCacheCheck, err)
	}

	return nil
}

// newIncidentServer returns the gRPC server of the incident service, with the Node cache and the loopback client.
func newIncidentServer(
	ctx context.Context,
	config CompletedConfig,
	apiServer *aggregatedapiserver.Server,
) (*incidentserver.Server, error) {
	if err := startNodeCache(ctx, config.Nodes, apiServer); err != nil {
		return nil, fmt.Errorf("failed to start the cache of the Nodes: %w", err)
	}

	incidents, reports, err := resourceClients(config, apiServer)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clients of the Incidents and the IncidentReports: %w", err)
	}

	authenticator := authn.NewAuthenticator(
		config.Reviews,
		config.Options.TokenAudience,
		authn.WithCacheSize(config.Options.TokenCacheSize),
	)
	authorizer := authz.NewAuthorizer(config.Reviews, config.Options.AuthorizationNamespace, nil)

	service, err := incidentservice.NewIncidentService(
		ctx,
		incidents,
		incidentsConfig(config, apiServer),
		config.Nodes,
		config.Options.HistoryEnabled,
		config.Policies,
		incidentservice.WithReports(reports),
		incidentservice.WithTracerProvider(config.Tracer),
		incidentservice.WithOverrides(config.Overrides),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create the incident service: %w", err)
	}

	config.GRPC.InTapHandle = ratelimit.NewInFlightTap(config.Options.MaxCallsInFlight)
	config.GRPC.UnaryInterceptors = append(
		config.GRPC.UnaryInterceptors,
		authn.NewAuthenticationInterceptor(authenticator),
		authz.NewAuthorizationInterceptor(authorizer),
	)
	config.GRPC.UnaryInterceptors = append(config.GRPC.UnaryInterceptors, reportInterceptors(config.Options, service)...)

	grpcServer := config.GRPC.New()
	incidentv1.RegisterIncidentServiceV1Server(grpcServer, service)

	return grpcServer, nil
}

// resourceClients returns the clients of the Incidents and the IncidentReports: the loopback client for a database.
func resourceClients(
	config CompletedConfig,
	apiServer *aggregatedapiserver.Server,
) (client.Client, client.Client, error) {
	incidents, reports := config.Client, config.Client

	if !config.Options.Database() {
		return incidents, reports, nil
	}

	loopbackOptions := client.Options{Scheme: kubeclient.NewScheme(true)}

	loopback, err := client.New(apiServer.GenericAPIServer.LoopbackClientConfig, loopbackOptions)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the loopback client of the apiserver: %w", err)
	}

	if config.Options.IncidentsInDatabase() {
		incidents = loopback
	}

	if config.Options.ReportsInDatabase() {
		reports = loopback
	}

	return incidents, reports, nil
}

// incidentsConfig returns the configuration of the API server of the Incidents: the loopback client for a database.
func incidentsConfig(config CompletedConfig, apiServer *aggregatedapiserver.Server) *rest.Config {
	if config.Options.IncidentsInDatabase() {
		return apiServer.GenericAPIServer.LoopbackClientConfig
	}

	return config.ClientConfig
}

// reportInterceptors returns the interceptors after the authorization: the validation and the rate limits.
func reportInterceptors(
	opts apiserveroptions.CompletedOptions,
	service *incidentservice.IncidentService,
) []grpc.UnaryServerInterceptor {
	chain := []grpc.UnaryServerInterceptor{incidentvalidation.NewInterceptor()}

	if opts.PrimaryLimits.Enabled {
		chain = append(chain, ratelimit.NewPrimaryInterceptor(opts.PrimaryLimits, nil))
	}

	if opts.SecondaryLimits.Enabled {
		chain = append(chain, ratelimit.NewSecondaryInterceptor(service.RequestImpacts, opts.SecondaryLimits, nil))
	}

	klog.InfoS("The rate limits of the incident gRPC API",
		"primary", opts.PrimaryLimits.Enabled,
		"secondary", opts.SecondaryLimits.Enabled)

	return chain
}
