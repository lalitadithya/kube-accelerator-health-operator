// Package app makes the command of the apiserver. It connects the options, the
// configuration, the aggregated API server and the gRPC server of the incident
// service.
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

// NewAPIServerCommand returns the command of the apiserver, with the default
// options.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: NewCommandStartWardleServer
func NewAPIServerCommand() *cobra.Command {
	s := options.NewServerRunOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "apiserver",
		Long: `The apiserver is the front door of the accelerator health pipeline: it serves
each API of the pipeline. Each replica serves the same APIs, keeps no state of
its own, and runs no controller.

The incident gRPC API, on --grpc-port. The knowledge plugins report incidents
to it with the IncidentServiceV1 API. The apiserver writes the incidents of each
node to the Incident with the name of the node. It accepts only the faults of
nodes and of devices, and only for a Node that exists. Its safeguards drop
each incident with the status INFO or with the dry-run flag, an incident that
no rule of the PipelinePolicies can select, alone or in the failures that it
changes in the Incident, and an incident whose policies all have a TRIPPED
circuit breaker; they never drop another RESOLVED incident. The apiserver reads
the PipelinePolicies when it starts. With
--history-enabled, it creates an IncidentReport for each incident, next to the
writes: the history of the incidents. The name of a report is the hash of its
spec, so an identical resend adds no report. After the write of an Incident,
the reply stops the reports that are not created yet. A failed or a stopped
report does not change the reply.

The preflight admission webhook of the lifecycle stage, at /preflight/mutate
on the secure port. The kube-apiserver calls it with no credentials.

The mode: with no --mongodb-uri-file, the Incidents and the IncidentReports
are custom resources, and the apiserver serves no API group. With
--mongodb-uri-file, the apiserver is also an aggregated API server: it serves
the Incidents, their status and the IncidentReports in the API group
api.accelerator-health.node.x-k8s.io, from MongoDB, with the semantics of their
CRDs. The kube-apiserver sends the requests of this group to it, as an
APIService tells it. The apiserver authenticates and authorizes each request
with the kube-apiserver. The incident service then writes the Incidents and the
reports with the loopback client of the apiserver. Each replica serves each
request, also a later page of a list that another replica started.`,

		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()

			fs := cmd.Flags()

			// The feature gates and the logging configuration apply first, so
			// that [cliflag.PrintFlags] logs the flags with the final
			// configuration.
			if err := s.GenericServerRunOptions.ComponentGlobalsRegistry.Set(); err != nil {
				return err
			}

			// Each line of the JSON format names the module and the version, as in NVSentinel.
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

// Run runs the apiserver until ctx ends, or until a part of it fails. Then the
// shutdown has one path (see server.PreparedServer.Run): /readyz fails at
// once, the gRPC server stops, and then the aggregated API server. Run returns
// nil after a clean shutdown.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.RunWardleServer
func Run(ctx context.Context, opts options.CompletedOptions) error {
	// These first log lines help to find the cause of a problem. Only the start line has the commit and the date of
	// the build.
	// NVSentinel: fault-quarantine/main.go: run
	build := version.Get()
	klog.InfoS("Starting "+Module, append(logfields.Unlogged(), "commit", build.GitCommit, "date", build.BuildDate,
		"goVersion", build.GoVersion)...)

	klog.InfoS("Golang settings", "GOGC", os.Getenv("GOGC"), "GOMAXPROCS", os.Getenv("GOMAXPROCS"),
		"GOTRACEBACK", os.Getenv("GOTRACEBACK"))

	// The certificate watcher and the client of controller-runtime log through
	// this logger.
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

// CreateServer creates the generic API server, and then the gRPC server with the incident service. In the MongoDB
// mode, the incident service uses the loopback client of the generic server, so the generic server comes first.
func CreateServer(config CompletedConfig) (*server.Server, error) {
	s, err := config.APIServer.New()
	if err != nil {
		return nil, err
	}

	// The generic server shuts its own tracer provider down. The provider of the traces flushes their last spans at
	// the end of the server too.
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

// addIncidentService creates the gRPC server of s, with the incident service. In the CRD mode, the service writes
// the custom resources with the client of the kube-apiserver. In the MongoDB mode, it writes the Incidents and the
// IncidentReports with the loopback client of the generic server: the requests stay in the process, and the loopback
// user has every right in its own server. The client of the kube-apiserver still reads the Nodes.
//
// A chain of interceptors runs before the service, in this order. A request that one interceptor refuses does not
// reach the next one. Thus a request that fails the authentication or the authorization uses no budget of a node:
//
//   - The authentication checks the token of the caller with a TokenReview, and puts the caller in the context.
//   - The authorization checks the nodes of the batch against the node name of the token of the caller. It reads no
//     Node.
//   - The primary limits count the request for each node, when they are on.
//   - The secondary limits take a token for each impact of the batch, when they are on. The service keeps the tokens
//     of the impacts whose state it changes, and gives back the other tokens.
//
// The safeguards of the service read the PipelinePolicies of the start. They read the states of the circuit breakers
// from an informer of the ConfigMaps of their namespace (see watchBreakers).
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

// interceptors returns the interceptors of the reports after the authentication: the authorization, and each rate
// limit that is on. A limit that is off has no interceptor, and takes no token.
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

// watchBreakers returns the states of the circuit breakers, from an informer of the ConfigMaps of their namespace (see
// incidentservice.BreakerWatch). The informer runs with the gRPC server: it starts with the server, and stops at its
// shutdown. /readyz fails until the informer has synced, so no request comes before the states.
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
