package app

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	genericapiserver "k8s.io/apiserver/pkg/server"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/cli/globalflag"
	"k8s.io/component-base/logs"
	logsapi "k8s.io/component-base/logs/api/v1"
	"k8s.io/component-base/term"
	"k8s.io/component-base/version"
	"k8s.io/component-base/version/verflag"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcvalidation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	incidentservice "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/service"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/memlimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// Module names the process in the start line, and in each line of the JSON log format.
const Module = "apiserver"

// NewAPIServerCommand returns the command of the apiserver, with the default options.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: NewCommandStartWardleServer
func NewAPIServerCommand() *cobra.Command {
	s := options.NewServerRunOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "apiserver",
		Long: `The apiserver is the front door of the accelerator health pipeline. It
serves the incident gRPC API for the reports of the knowledge plugins, and the
preflight webhook of the lifecycle stage. It writes the incidents of each node
to the Incident of that node. With --mongodb-uri-file, it also serves the
Incidents and the IncidentReports from MongoDB as an aggregated API server.`,

		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()

			fs := cmd.Flags()

			if err := s.GenericServerRunOptions.ComponentGlobalsRegistry.Set(); err != nil {
				return fmt.Errorf("failed to set the versions and the feature gates: %w", err)
			}

			logfields.Set("module", Module, "version", productversion.Get())

			if err := logsapi.ValidateAndApply(s.Logs, utilfeature.DefaultFeatureGate); err != nil {
				return fmt.Errorf("failed to apply the log options: %w", err)
			}

			cliflag.PrintFlags(fs)

			completedOptions, err := s.Complete()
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
	namedFlagSets := s.Flags()
	verflag.AddFlags(namedFlagSets.FlagSet("global"))
	globalflag.AddGlobalFlags(namedFlagSets.FlagSet("global"), cmd.Name(), logs.SkipLoggingConfigurationFlags())

	for _, f := range namedFlagSets.FlagSets {
		fs.AddFlagSet(f)
	}

	cols, _, _ := term.TerminalSize(cmd.OutOrStdout())
	cliflag.SetUsageAndHelpFunc(cmd, namedFlagSets, cols)

	return cmd
}

// Run runs the apiserver until ctx ends or a part of it fails, and returns nil after a clean shutdown.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.RunWardleServer
// NVSentinel: fault-quarantine/main.go: main
func Run(ctx context.Context, opts options.CompletedOptions) error {
	build := version.Get()
	klog.InfoS("Starting "+Module, append(logfields.Unlogged(), "commit", build.GitCommit, "date", build.BuildDate,
		"goVersion", build.GoVersion)...)

	klog.InfoS("Golang settings", "GOGC", os.Getenv("GOGC"), "GOMAXPROCS", os.Getenv("GOMAXPROCS"),
		"GOTRACEBACK", os.Getenv("GOTRACEBACK"))

	ctrllog.SetLogger(klog.NewKlogr())
	memlimit.Start(ctx, memlimit.CgroupRoot, memlimit.Interval)

	config, err := NewConfig(ctx, opts)
	if err != nil {
		return fmt.Errorf("failed to create the configuration: %w", err)
	}

	s, err := CreateServer(config.Complete())
	if err != nil {
		return fmt.Errorf("failed to create the server: %w", err)
	}

	prepared, err := s.PrepareRun()
	if err != nil {
		s.GenericAPIServer.Destroy()

		return fmt.Errorf("failed to prepare the server: %w", err)
	}

	if err := prepared.Run(ctx); err != nil {
		return fmt.Errorf("failed to serve the APIs: %w", err)
	}

	return nil
}

// CreateServer creates the generic API server with the preflight webhook, and then the gRPC server.
func CreateServer(config CompletedConfig) (*server.Server, error) {
	s, err := config.APIServer.New()
	if err != nil {
		return nil, fmt.Errorf("failed to create the aggregated API server: %w", err)
	}

	s.GenericAPIServer.RegisterDestroyFunc(func() {
		if err := config.Tracer.Shutdown(context.Background()); err != nil {
			klog.ErrorS(err, "Failed to shut down the tracer provider of the incident service")
		}
	})

	if err := addPreflightWebhook(config, s); err != nil {
		s.GenericAPIServer.Destroy()

		return nil, fmt.Errorf("failed to add the preflight webhook: %w", err)
	}

	if err := addIncidentService(config, s); err != nil {
		s.GenericAPIServer.Destroy()

		return nil, fmt.Errorf("failed to add the incident service: %w", err)
	}

	return s, nil
}

// preflightHook is the name of the post-start hook that starts the writes of the entry of the preflight webhook.
const preflightHook = "start-preflight-webhook-entry"

// configMapsHook is the name of the post-start hook that starts the cache of the ConfigMaps of the preflight webhook.
const configMapsHook = "start-preflight-configmaps"

// addPreflightWebhook serves the preflight webhook, and starts the cache of its ConfigMaps and the writes of its entry.
func addPreflightWebhook(config CompletedConfig, s *server.Server) error {
	s.GenericAPIServer.Handler.NonGoRestfulMux.Handle(preflight.Path, config.Preflight.Handler())

	if err := s.GenericAPIServer.AddPostStartHook(configMapsHook, func(hook genericapiserver.PostStartHookContext) error {
		go func() {
			if err := config.Preflight.Start(hook); err != nil {
				klog.ErrorS(err, "Failed to run the cache of the preflight webhook")
			}
		}()

		return nil
	}); err != nil {
		return fmt.Errorf("failed to add the hook %s: %w", configMapsHook, err)
	}

	configuration := config.Preflight.Configuration()
	if configuration == nil {
		return nil
	}

	if err := s.GenericAPIServer.AddPostStartHook(preflightHook, func(hook genericapiserver.PostStartHookContext) error {
		go preflight.ApplyConfiguration(hook, config.Client, configuration)

		return nil
	}); err != nil {
		return fmt.Errorf("failed to add the hook %s: %w", preflightHook, err)
	}

	return nil
}

// addIncidentService creates the gRPC server of s, with the incident service and the chain of its interceptors.
func addIncidentService(config CompletedConfig, s *server.Server) error {
	resources := config.Client

	if config.Options.MongoDB() {
		var err error

		resources, err = client.New(s.GenericAPIServer.LoopbackClientConfig,
			client.Options{Scheme: kubeclient.NewScheme(true)})
		if err != nil {
			return fmt.Errorf("failed to create the loopback client of the apiserver: %w", err)
		}
	}

	validator := grpcauth.NewValidator(config.TokenReviews, config.Options.TokenAudience,
		grpcauth.WithCacheSize(config.Options.TokenCacheSize))

	privileged, err := grpcauth.PrivilegedUsernames(config.Options.PrivilegedServiceAccounts)
	if err != nil {
		return fmt.Errorf("failed to parse the privileged service accounts: %w", err)
	}

	service, err := incidentservice.NewIncidentService(resources, config.Client, config.Options.HistoryEnabled,
		config.Policies, incidentservice.WithTracerProvider(config.Tracer),
		incidentservice.WithIncidentController(config.APIServer.ExtraConfig.IncidentController))
	if err != nil {
		return fmt.Errorf("failed to create the incident service: %w", err)
	}

	config.GRPC.UnaryInterceptors = append(config.GRPC.UnaryInterceptors,
		grpcratelimit.NewInFlightInterceptor(config.Options.MaxCallsInFlight),
		grpcauth.NewUnaryServerInterceptor(validator, privileged))
	config.GRPC.UnaryInterceptors = append(config.GRPC.UnaryInterceptors, interceptors(config.Options, service)...)

	s.GRPC = config.GRPC.New()
	incidentv1.RegisterIncidentServiceV1Server(s.GRPC, service)

	return nil
}

// interceptors returns the interceptors of the reports after the authentication: authorization, validation, limits.
func interceptors(opts options.CompletedOptions,
	service *incidentservice.IncidentService) []grpc.UnaryServerInterceptor {
	chain := []grpc.UnaryServerInterceptor{grpcauth.NewAuthorizationInterceptor(), grpcvalidation.NewInterceptor()}

	if opts.PrimaryLimits.Enabled {
		chain = append(chain, grpcratelimit.NewPrimaryInterceptor(opts.PrimaryLimits, nil))
	}

	if opts.SecondaryLimits.Enabled {
		chain = append(chain, grpcratelimit.NewSecondaryInterceptor(service.RequestImpacts, opts.SecondaryLimits, nil))
	}

	klog.InfoS("The rate limits of the incident gRPC API", "primary", opts.PrimaryLimits.Enabled,
		"secondary", opts.SecondaryLimits.Enabled)

	return chain
}
