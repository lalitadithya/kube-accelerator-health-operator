// Package app makes the command of the router. It connects the options, the
// configuration, the gRPC server and the controller-runtime manager of the TTL
// controller and of the node condition controller.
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
	"k8s.io/utils/clock"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/router/app/options"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/nodeconditions"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/service"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/ttl"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
)

// NewRouterCommand returns the command of the router, with the default
// options.
func NewRouterCommand() *cobra.Command {
	s := options.NewServerRunOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "router",
		Long: `The router is the entry point of the accelerator health pipeline. The
knowledge plugins report incidents to it with the IncidentServiceV1 gRPC API.

The router writes the incidents of each node to the Incident with the name of
the node. It accepts only the faults of nodes and of devices, and only for a
Node that exists.

The replicas of the router elect a leader, which runs the TTL controller and
the node condition controller. The TTL controller deletes an Incident when its
Node is gone or replaced, when its failures are resolved and no quarantine
holds its node, or when it is older than --incident-ttl. The node condition
controller applies each type of failure of an Incident to a condition of its
Node, such as NodeFailed. Each replica serves the gRPC API.

After the write of the Incident of a node, each replica sends the incidents of
the node to the apiserver, as IncidentReports: the history of the incidents.
The send is best effort, so it never changes the reply. Turn it off with
--history-enabled=false.`,

		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()

			fs := cmd.Flags()

			// The logging configuration applies first, so that
			// [cliflag.PrintFlags] logs the flags with the final configuration.
			if err := logsapi.ValidateAndApply(s.Logs, s.FeatureGate); err != nil {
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

// Run runs the router until ctx ends. It returns nil after a clean shutdown.
func Run(ctx context.Context, opts options.CompletedOptions) error {
	// These first log lines help to find the cause of a problem.
	klog.Infof("Version: %+v", version.Get())

	klog.InfoS("Golang settings", "GOGC", os.Getenv("GOGC"), "GOMAXPROCS", os.Getenv("GOMAXPROCS"),
		"GOTRACEBACK", os.Getenv("GOTRACEBACK"))

	// The certificate watcher, the client and the manager of controller-runtime
	// log through this logger.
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

	if err := CreateControllers(completed); err != nil {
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

	incidentv1.RegisterIncidentServiceV1Server(s, service.NewIncidentService(config.Client, config.History))

	return s, nil
}

// CreateControllers registers the TTL controller and the node condition
// controller with the manager. Each controller reads the cache of the manager.
// A read from the API server confirms each delete of an Incident, and each
// removal of the finalizer of the node condition controller.
func CreateControllers(config CompletedConfig) error {
	mgr := config.Manager

	reconciler := ttl.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), config.Options.IncidentTTL,
		clock.RealClock{})
	if err := reconciler.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("failed to set up the %s controller: %w", ttl.Name, err)
	}

	conditions := nodeconditions.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), clock.RealClock{})
	if err := conditions.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("failed to set up the %s controller: %w", nodeconditions.Name, err)
	}

	return nil
}
