// Package app makes the command of the controller-manager. It connects the options, the table of the controllers, the
// configuration and the controller-runtime manager.
package app

import (
	"context"
	"fmt"
	"os"
	"time"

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

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// NewControllerManagerCommand returns the command of the controller-manager, with the default options.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: NewControllerManagerCommand
func NewControllerManagerCommand() *cobra.Command {
	o := options.NewOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "controller-manager",
		Long: `The controller-manager runs the controllers of the accelerator health
pipeline. Each process runs exactly one controller, which --controller selects.
The replicas of a controller elect a leader with a lease that has the name of
the controller, and only the leader runs the controller.

The controllers:

  quarantine      quarantines the nodes of the open Incidents, as the
                  PipelinePolicies say, and lifts the quarantine after the
                  revalidation;
  drainer         moves the workloads off the quarantined nodes;
  remediation     asks a remediation plugin to repair the drained nodes, with a
                  RemediationRequest;
  revalidation    tests a node after its failures are resolved, with a
                  ValidationRequest;
  lifecycle       runs the tests of the ValidationRequests, and logs the new
                  Nodes and the pods of the gangs;
  ttl             deletes an Incident when its Node is gone or replaced, when its
                  failures are resolved and no quarantine holds the node, or
                  when it is older than --incident-ttl;
  nodeconditions  applies each type of failure of an Incident to a condition of
                  its Node, such as NodeFailed.

The stages read their PipelinePolicies, and the lifecycle controller its
ValidationTests, once, when they start. A controller does not start when a rule
does not compile.`,

		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()

			fs := cmd.Flags()

			// The logging configuration applies first, so that [cliflag.PrintFlags] logs the flags with the final
			// configuration. Each line of the JSON format names the module, the controller of the process, and
			// the version, as in NVSentinel.
			logfields.Set("module", o.Controller(), "version", productversion.Get())

			if err := logsapi.ValidateAndApply(o.Logs, o.FeatureGate); err != nil {
				return err
			}

			cliflag.PrintFlags(fs)

			completedOptions, err := o.Complete(ctx)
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
	namedFlagSets := o.Flags()
	verflag.AddFlags(namedFlagSets.FlagSet("global"))
	globalflag.AddGlobalFlags(namedFlagSets.FlagSet("global"), cmd.Name(), logs.SkipLoggingConfigurationFlags())

	for _, f := range namedFlagSets.FlagSets {
		fs.AddFlagSet(f)
	}

	cols, _, _ := term.TerminalSize(cmd.OutOrStdout())
	cliflag.SetUsageAndHelpFunc(cmd, namedFlagSets, cols)

	return cmd
}

// Run runs the controller of the process until ctx ends. It returns nil after a clean shutdown: the leader releases
// its lease at once.
func Run(ctx context.Context, opts options.CompletedOptions) error {
	// These first log lines help to find the cause of a problem. Only the start line has the commit and the date of
	// the build.
	// NVSentinel: fault-quarantine/main.go: run
	build := version.Get()
	klog.InfoS("Starting "+opts.Controller(), append(logfields.Unlogged(), "commit", build.GitCommit, "date",
		build.BuildDate, "goVersion", build.GoVersion)...)

	klog.InfoS("Golang settings", "GOGC", os.Getenv("GOGC"), "GOMAXPROCS", os.Getenv("GOMAXPROCS"),
		"GOTRACEBACK", os.Getenv("GOTRACEBACK"))

	// controller-runtime logs through this logger.
	ctrllog.SetLogger(klog.NewKlogr())

	registerMetrics()

	config, err := NewConfig(ctx, opts)
	if err != nil {
		return err
	}

	completed := config.Complete()

	if err := completed.Controller.Setup(ctx, completed.Manager); err != nil {
		return err
	}

	klog.InfoS("Starting the controller", "controller", opts.Controller(),
		"lease", opts.LeaderElection.ResourceNamespace+"/"+opts.LeaderElection.ResourceName)

	err = completed.Manager.Start(ctx)

	// The provider exports the last spans before the process ends.
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tracerShutdownTimeout)
	defer cancel()

	return utilerrors.NewAggregate([]error{err, completed.TracerProvider.Shutdown(shutdownCtx)})
}

// tracerShutdownTimeout is the longest wait for the export of the last spans at the end of the process.
const tracerShutdownTimeout = 5 * time.Second
