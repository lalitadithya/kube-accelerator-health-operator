// Package app does all of the work necessary to create the router: it binds
// together the options, the configuration and the gRPC server.
package app

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/cli/globalflag"
	"k8s.io/component-base/logs"
	logsapi "k8s.io/component-base/logs/api/v1"
	"k8s.io/component-base/term"
	"k8s.io/component-base/version"
	"k8s.io/component-base/version/verflag"
	"k8s.io/klog/v2"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/router/app/options"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/service"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
)

// NewRouterCommand creates a *cobra.Command object with default parameters
func NewRouterCommand() *cobra.Command {
	s := options.NewServerRunOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "router",
		Long: `The router is the entry point of the accelerator health pipeline. Knowledge
plugins report incidents to it over gRPC, with the IncidentServiceV1 API.

The router writes the incidents of each node to the Incident of the node, an
accelerator-health.node.x-k8s.io/v1alpha1 resource named after the node. This
prototype supports only node faults: the impact of an incident has the
component kind node, and its identifier is the node name.`,

		// stop printing usage when the command errors
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()
			fs := cmd.Flags()

			// Activate logging as soon as possible, after that
			// show flags with the final logging configuration.
			if err := logsapi.ValidateAndApply(s.Logs, s.FeatureGate); err != nil {
				return err
			}
			cliflag.PrintFlags(fs)

			// set default options
			completedOptions, err := s.Complete(ctx)
			if err != nil {
				return err
			}

			// validate options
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

// Run runs the router until ctx ends. It returns nil after a clean shutdown.
func Run(ctx context.Context, opts options.CompletedOptions) error {
	// To help debugging, immediately log version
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

	completed, err := config.Complete()
	if err != nil {
		return err
	}

	s, err := CreateServer(completed)
	if err != nil {
		return err
	}

	return s.PrepareRun().Run(ctx)
}

// CreateServer creates the gRPC server of the router and registers its
// services on it.
func CreateServer(config CompletedConfig) (*server.Server, error) {
	s, err := config.Server.New()
	if err != nil {
		return nil, err
	}

	incidentv1.RegisterIncidentServiceV1Server(s, service.NewIncidentService(config.Client))

	return s, nil
}
