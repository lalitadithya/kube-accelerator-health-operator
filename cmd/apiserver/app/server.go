package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apiserver/pkg/server/healthz"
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentservice"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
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
				return err
			}

			logfields.Set("module", Module, "version", productversion.Get())

			if err := logsapi.ValidateAndApply(s.Logs, utilfeature.DefaultFeatureGate); err != nil {
				return err
			}

			cliflag.PrintFlags(fs)

			completedOptions, err := s.Complete(ctx)
			if err != nil {
				return err
			}

			if errs := completedOptions.Validate(); len(errs) != 0 {
				return utilerrors.NewAggregate(errs)
			}

			return Run(ctx, completedOptions)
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
func Run(ctx context.Context, opts options.CompletedOptions) error {
	// NVSentinel: fault-quarantine/main.go: run
	build := version.Get()
	klog.InfoS("Starting "+Module, append(logfields.Unlogged(), "commit", build.GitCommit, "date", build.BuildDate,
		"goVersion", build.GoVersion)...)

	klog.InfoS("Golang settings", "GOGC", os.Getenv("GOGC"), "GOMAXPROCS", os.Getenv("GOMAXPROCS"),
		"GOTRACEBACK", os.Getenv("GOTRACEBACK"))

	ctrllog.SetLogger(klog.NewKlogr())

	config, err := NewConfig(ctx, opts)
	if err != nil {
		return err
	}

	s, err := CreateServer(config.Complete())
	if err != nil {
		return err
	}

	prepared, err := s.PrepareRun()
	if err != nil {
		s.GenericAPIServer.Destroy()

		return err
	}

	return prepared.Run(ctx)
}

// CreateServer creates the generic API server, and then the gRPC server with the incident service.
func CreateServer(config CompletedConfig) (*server.Server, error) {
	s, err := config.APIServer.New()
	if err != nil {
		return nil, err
	}

	s.GenericAPIServer.RegisterDestroyFunc(func() {
		if err := config.Tracer.Shutdown(context.Background()); err != nil {
			klog.ErrorS(err, "Failed to shut down the tracer provider of the incident service")
		}
	})

	if err := addIncidentService(config, s); err != nil {
		s.GenericAPIServer.Destroy()

		return nil, err
	}

	return s, nil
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

	validator, err := grpcauth.NewValidator(config.TokenReviews, config.Options.TokenAudience,
		grpcauth.WithCacheSize(config.Options.TokenCacheSize))
	if err != nil {
		return fmt.Errorf("failed to create the token validator of the gRPC API: %w", err)
	}

	privileged, err := grpcauth.PrivilegedUsernames(config.Options.PrivilegedServiceAccounts)
	if err != nil {
		return err
	}

	config.GRPC.UnaryInterceptors = append(config.GRPC.UnaryInterceptors,
		grpcauth.NewUnaryServerInterceptor(validator, privileged))
	config.GRPC.UnaryInterceptors = append(config.GRPC.UnaryInterceptors, interceptors(config.Options)...)

	states, err := watchBreakers(config, s)
	if err != nil {
		return err
	}

	if s.GRPC, err = config.GRPC.New(); err != nil {
		return err
	}

	incidentv1.RegisterIncidentServiceV1Server(s.GRPC, incidentservice.NewIncidentService(resources, config.Client,
		config.Options.HistoryEnabled, incidentservice.NewSafeguards(config.Policies, states),
		incidentservice.WithTracerProvider(config.Tracer)))

	return nil
}

// interceptors returns the interceptors of the reports after the authentication: the authorization and the limits.
func interceptors(opts options.CompletedOptions) []grpc.UnaryServerInterceptor {
	report := incidentv1.IncidentServiceV1_Report_FullMethodName
	chain := []grpc.UnaryServerInterceptor{grpcauth.NewAuthorizationInterceptor(report, incidentservice.RequestNodes)}

	if opts.PrimaryLimits.Enabled {
		chain = append(chain, grpcratelimit.NewPrimaryInterceptor(report, incidentservice.RequestNodes,
			opts.PrimaryLimits, nil))
	}

	if opts.SecondaryLimits.Enabled {
		chain = append(chain, grpcratelimit.NewSecondaryInterceptor(report, incidentservice.RequestImpacts,
			opts.SecondaryLimits, nil))
	}

	klog.InfoS("The rate limits of the incident gRPC API", "primary", opts.PrimaryLimits.Enabled,
		"secondary", opts.SecondaryLimits.Enabled)

	return chain
}

// watchBreakers returns the states of the circuit breakers, from an informer that runs with the gRPC server.
func watchBreakers(config CompletedConfig, s *server.Server) (incidentservice.BreakerStates, error) {
	watch := incidentservice.NewBreakerWatch(config.ConfigMaps, config.Options.CircuitBreakerNamespace)

	config.GRPC.SecureServing.Background = append(config.GRPC.SecureServing.Background,
		func(ctx context.Context) error {
			watch.Run(ctx)

			return nil
		})

	if err := s.GenericAPIServer.AddReadyzChecks(healthz.NamedCheck("circuit-breakers", func(*http.Request) error {
		if !watch.HasSynced() {
			return errors.New("the cache of the circuit breakers has not synced")
		}

		return nil
	})); err != nil {
		return nil, fmt.Errorf("failed to add the readiness check of the circuit breakers: %w", err)
	}

	return watch, nil
}
