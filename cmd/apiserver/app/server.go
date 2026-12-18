// Package app makes the command of the apiserver. It connects the options, the
// configuration, the aggregated API server and the gRPC server of the incident
// service.
package app

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/cli/globalflag"
	"k8s.io/component-base/logs"
	logsapi "k8s.io/component-base/logs/api/v1"
	"k8s.io/component-base/term"
	"k8s.io/component-base/version"
	"k8s.io/component-base/version/verflag"
	"k8s.io/klog/v2"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/history"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentservice"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
)

// NewAPIServerCommand returns the command of the apiserver, with the default
// options.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: NewCommandStartWardleServer
func NewAPIServerCommand() *cobra.Command {
	s := options.NewServerRunOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "apiserver",
		Long: `The apiserver is the front door of the accelerator health pipeline: it serves
each API of the pipeline. Each replica serves the same APIs, and runs no
controller.

The incident gRPC API, on --grpc-port. The knowledge plugins report incidents
to it with the IncidentServiceV1 API. The apiserver writes the incidents of each
node to the Incident with the name of the node. It accepts only the faults of
nodes and of devices, and only for a Node that exists. After the write, it
writes the incidents as IncidentReports: the history of the incidents. The
write of the history is best effort, so it never changes the reply. Turn it
off with --history-enabled=false.

The aggregated API, in the API group api.accelerator-health.node.x-k8s.io. The
kube-apiserver sends the requests of this group to the apiserver, as an
APIService tells it. Thus "kubectl get incidentreports" works. The apiserver
authenticates and authorizes each request with the kube-apiserver. It keeps the
IncidentReports in the SQLite file of --sqlite-path, or else in the MongoDB of
--mongodb-uri-file. The name of a report is the hash of its spec, so a
heartbeat of a stored report writes nothing. The API serves create, get and
list of the reports, with no watch, no update and no delete. With
--serve-incidents, it also serves the Incidents of the pipeline in its group,
with the semantics of their CRD, and keeps them in MongoDB. The incident
service then writes the Incidents there.

One replica can keep the reports in SQLite. Two or more replicas keep the
Incidents and the reports in MongoDB: no --sqlite-path. Then each replica
serves each request, also a later page of a list that another replica started.

The preflight admission webhook of the lifecycle stage, at /preflight/mutate
on the same port. The kube-apiserver calls it with no credentials.`,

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
	// These first log lines help to find the cause of a problem.
	klog.Infof("Version: %+v", version.Get())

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

// CreateServer creates the aggregated API server, the history over its storage of the reports, and the gRPC server
// with the incident service. The history writes the reports in process, so the incident service needs the storage of
// the reports first.
func CreateServer(config CompletedConfig) (*server.Server, error) {
	s, err := config.APIServer.New()
	if err != nil {
		return nil, err
	}

	if err := addIncidentService(config, s); err != nil {
		s.GenericAPIServer.Destroy()

		return nil, err
	}

	return s, nil
}

// addIncidentService creates the gRPC server of s, with the incident service. With the history on, the gRPC server
// runs the writer of the history as a sink: it stops after the gRPC server.
func addIncidentService(config CompletedConfig, s *server.Server) error {
	var writer *history.Writer

	if config.Options.HistoryEnabled {
		var err error
		if writer, err = history.NewWriter(s.Reports, config.Options.History); err != nil {
			return err
		}

		config.GRPC.Sinks = append(config.GRPC.Sinks, writer.Run)
	}

	var err error
	if s.GRPC, err = config.GRPC.New(); err != nil {
		return err
	}

	incidentv1.RegisterIncidentServiceV1Server(s.GRPC, incidentservice.NewIncidentService(config.Client, writer))

	return nil
}
