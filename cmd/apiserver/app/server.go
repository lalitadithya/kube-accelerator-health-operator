// Package app makes the command of the apiserver. It connects the options, the
// configuration and the aggregated API server of the apiserver.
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

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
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
		Long: `The apiserver keeps the history of the incidents as IncidentReports. It
serves them as an aggregated API server, in the API group
apiserver.accelerator-health.node.x-k8s.io. The kube-apiserver sends the
requests of this group to the apiserver, as an APIService tells it. Thus
"kubectl get incidentreports" works.

The apiserver authenticates and authorizes each request with the kube-apiserver.
It keeps the IncidentReports in the SQLite file of --sqlite-path. The name of a
report is the hash of its spec, so a heartbeat of a stored report writes
nothing. The API serves create, get and list, with no watch, no update and no
delete.

With --serve-incidents, it also serves the Incidents of the pipeline in its
group, with the semantics of their CRD. It keeps them in the MongoDB of
--mongodb-uri-file.`,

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

// Run runs the apiserver until ctx ends. When ctx ends, /readyz fails at once.
// The apiserver serves for the time of --shutdown-delay-duration, so that the
// kube-apiserver stops to send requests to it. Then it waits for the requests
// in flight, and returns nil.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.RunWardleServer
func Run(ctx context.Context, opts options.CompletedOptions) error {
	// These first log lines help to find the cause of a problem.
	klog.Infof("Version: %+v", version.Get())

	klog.InfoS("Golang settings", "GOGC", os.Getenv("GOGC"), "GOMAXPROCS", os.Getenv("GOMAXPROCS"),
		"GOTRACEBACK", os.Getenv("GOTRACEBACK"))

	config, err := NewConfig(ctx, opts)
	if err != nil {
		return err
	}

	server, err := config.Complete().New()
	if err != nil {
		return err
	}

	return server.PrepareRun().RunWithContext(ctx)
}
