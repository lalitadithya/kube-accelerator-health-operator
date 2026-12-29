package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/healthz"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/auditfile"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcaudit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcvalidation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentwebhook"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	incidentservice "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/service"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/memlimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// Module names the process in the start line, and in each line of the JSON log format.
const Module = "apiserver"

// NewAPIServerCommand returns the command of the apiserver, with the default options.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: NewCommandStartWardleServer
func NewAPIServerCommand() *cobra.Command {
	runOptions := apiserveroptions.NewServerRunOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "apiserver",
		Long: `The apiserver is the front door of the accelerator health pipeline. It
serves the incident gRPC API for the reports of the agents, and the preflight
webhook of the lifecycle stage. It writes the incidents of each node to the
Incident of that node. With --mongodb-uri-file or --postgresql-uri-file, it
also serves the resources of --incidents-storage and --history-storage that
live in MongoDB or PostgreSQL, as an aggregated API server.`,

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

	apiServer, err := CreateServer(ctx, config.Complete())
	if err != nil {
		return fmt.Errorf("failed to create the server: %w", err)
	}

	prepared, err := apiServer.PrepareRun()
	if err != nil {
		apiServer.GenericAPIServer.Destroy()

		return fmt.Errorf("failed to prepare the server: %w", err)
	}

	if err := prepared.Run(ctx); err != nil {
		return fmt.Errorf("failed to serve the APIs: %w", err)
	}

	return nil
}

// CreateServer creates the generic API server with the preflight webhook, and then the gRPC server.
func CreateServer(ctx context.Context, config CompletedConfig) (*server.Server, error) {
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

	if err := addIncidentService(ctx, config, apiServer); err != nil {
		apiServer.GenericAPIServer.Destroy()

		return nil, fmt.Errorf("failed to add the incident service: %w", err)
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

	return apiServer, nil
}

// auditPruneHook is the name of the post-start hook that removes the old audit files of the gone pods each hour.
const auditPruneHook = "prune-audit-files"

// auditPrunePeriod is the time between two removals of the old audit files, after the removal at the start.
const auditPrunePeriod = time.Hour

// preflightHook is the name of the post-start hook that starts the writes of the entry of the preflight webhook.
const preflightHook = "start-preflight-webhook-entry"

// preflightEntryCheck is the name of the check of /readyz that fails until a write of the entry succeeds.
const preflightEntryCheck = "preflight-webhook-entry"

// errNoEntry is the error of preflightEntryCheck before a write of the entry succeeds.
var errNoEntry = errors.New("the entry of the preflight webhook is not written yet")

// addPreflightWebhook serves the webhooks, writes the entry of the preflight webhook, and makes /readyz wait for it.
func addPreflightWebhook(config CompletedConfig, apiServer *server.Server) error {
	apiServer.GenericAPIServer.Handler.NonGoRestfulMux.Handle(preflight.Path, config.Preflight.Handler())

	if config.IncidentWebhook != nil {
		apiServer.GenericAPIServer.Handler.NonGoRestfulMux.Handle(incidentwebhook.Path, config.IncidentWebhook.Handler())
	}

	configuration := config.Preflight.Configuration()
	if configuration == nil {
		return nil
	}

	var entryWritten atomic.Bool

	startEntryWrites := func(hook genericapiserver.PostStartHookContext) error {
		go func() {
			written := preflight.ApplyConfiguration(hook, config.Client, configuration)
			entryWritten.Store(written)
		}()

		return nil
	}

	if err := apiServer.GenericAPIServer.AddPostStartHook(preflightHook, startEntryWrites); err != nil {
		return fmt.Errorf("failed to add the hook %s: %w", preflightHook, err)
	}

	entryCheck := healthz.NamedCheck(preflightEntryCheck, func(*http.Request) error {
		if !entryWritten.Load() {
			return errNoEntry
		}

		return nil
	})

	if err := apiServer.GenericAPIServer.AddReadyzChecks(entryCheck); err != nil {
		return fmt.Errorf("failed to add the check %s: %w", preflightEntryCheck, err)
	}

	return nil
}

// nodeCacheCheck is the name of the check of /readyz that fails until the first list of the Node cache.
const nodeCacheCheck = "node-cache"

// errNoNodeList is the error of nodeCacheCheck before the first list of the Node cache.
var errNoNodeList = errors.New("the cache of the Nodes has no first list yet")

// startNodeCache starts the Node cache until the destroy of apiServer, and makes /readyz wait for its first list.
func startNodeCache(ctx context.Context, nodes ctrlcache.Cache, apiServer *server.Server) error {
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

// addIncidentService creates the gRPC server of apiServer, with the incident service and the chain of its interceptors.
func addIncidentService(ctx context.Context, config CompletedConfig, apiServer *server.Server) error {
	if err := startNodeCache(ctx, config.Nodes, apiServer); err != nil {
		return fmt.Errorf("failed to start the cache of the Nodes: %w", err)
	}

	incidents, reports, err := resourceClients(config, apiServer)
	if err != nil {
		return fmt.Errorf("failed to create the clients of the Incidents and the IncidentReports: %w", err)
	}

	validator := grpcauth.NewValidator(
		config.Reviews,
		config.Options.TokenAudience,
		grpcauth.WithCacheSize(config.Options.TokenCacheSize),
	)
	reviewer := grpcauth.NewAccessReviewer(config.Reviews, config.Options.AuthorizationNamespace, nil)

	service, err := incidentservice.NewIncidentService(
		ctx,
		incidents,
		config.Nodes,
		config.Options.HistoryEnabled,
		config.Policies,
		incidentservice.WithReports(reports),
		incidentservice.WithTracerProvider(config.Tracer),
		incidentservice.WithIncidentController(config.APIServer.ExtraConfig.IncidentController),
		incidentservice.WithOverrides(config.Overrides),
	)
	if err != nil {
		return fmt.Errorf("failed to create the incident service: %w", err)
	}

	if policy := config.APIServer.ExtraConfig.AuditPolicy; policy != nil {
		auditInterceptor := grpcaudit.NewInterceptor(policy, config.APIServer.GenericConfig.AuditBackend)
		config.GRPC.UnaryInterceptors = append(config.GRPC.UnaryInterceptors, auditInterceptor)
	}

	config.GRPC.InTapHandle = grpcratelimit.NewInFlightTap(config.Options.MaxCallsInFlight)
	config.GRPC.UnaryInterceptors = append(
		config.GRPC.UnaryInterceptors,
		grpcauth.NewUnaryServerInterceptor(validator),
		grpcauth.NewAuthorizationInterceptor(reviewer),
	)
	config.GRPC.UnaryInterceptors = append(config.GRPC.UnaryInterceptors, reportInterceptors(config.Options, service)...)

	apiServer.GRPC = config.GRPC.New()
	incidentv1.RegisterIncidentServiceV1Server(apiServer.GRPC, service)

	return nil
}

// resourceClients returns the clients of the Incidents and the IncidentReports: the loopback client for a database.
func resourceClients(config CompletedConfig, apiServer *server.Server) (client.Client, client.Client, error) {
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

// reportInterceptors returns the interceptors after the authorization: the validation and the rate limits.
func reportInterceptors(
	opts apiserveroptions.CompletedOptions,
	service *incidentservice.IncidentService,
) []grpc.UnaryServerInterceptor {
	chain := []grpc.UnaryServerInterceptor{grpcvalidation.NewInterceptor()}

	if opts.PrimaryLimits.Enabled {
		chain = append(chain, grpcratelimit.NewPrimaryInterceptor(opts.PrimaryLimits, nil))
	}

	if opts.SecondaryLimits.Enabled {
		chain = append(chain, grpcratelimit.NewSecondaryInterceptor(service.RequestImpacts, opts.SecondaryLimits, nil))
	}

	klog.InfoS("The rate limits of the incident gRPC API",
		"primary", opts.PrimaryLimits.Enabled,
		"secondary", opts.SecondaryLimits.Enabled)

	return chain
}
