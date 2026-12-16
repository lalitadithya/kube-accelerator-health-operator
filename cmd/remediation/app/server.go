// Package app does all of the work necessary to create the remediation
// controller: it binds together the options, the configuration and the
// controller-runtime manager.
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

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/remediation/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
)

// NewRemediationCommand creates a *cobra.Command object with default parameters
func NewRemediationCommand() *cobra.Command {
	o := options.NewOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "remediation",
		Long: `The remediation controller is the remediation stage of the accelerator
health pipeline. It remediates the nodes that the drain stage drained, as the
RemediationPolicies say: it creates a RemediationRequest, which a remediation
plugin performs. It reads the RemediationPolicies when it starts, and does not
start when one of their rules does not compile.

It remediates only nodes and their devices yet, with the first step of the
recovery ladder of the failure, and records each remediation in the status of
its Incident. When the failures of a node are resolved after a full drain, it
revalidates the node: it creates a ValidationRequest with the tests of each
rule that matched a failure, and records the outcome in the condition
Revalidated of the Incident.`,

		// stop printing usage when the command errors
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()
			fs := cmd.Flags()

			// Activate logging as soon as possible, after that
			// show flags with the final logging configuration.
			if err := logsapi.ValidateAndApply(o.Logs, o.FeatureGate); err != nil {
				return err
			}
			cliflag.PrintFlags(fs)

			// set default options
			completedOptions, err := o.Complete(ctx)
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

// Run runs the remediation controller until ctx ends. It returns nil after a
// clean shutdown.
func Run(ctx context.Context, opts options.CompletedOptions) error {
	// To help debugging, immediately log version
	klog.Infof("Version: %+v", version.Get())

	klog.InfoS("Golang settings", "GOGC", os.Getenv("GOGC"), "GOMAXPROCS", os.Getenv("GOMAXPROCS"),
		"GOTRACEBACK", os.Getenv("GOTRACEBACK"))

	// controller-runtime logs through this logger.
	ctrllog.SetLogger(klog.NewKlogr())

	config, err := NewConfig(ctx, opts)
	if err != nil {
		return err
	}

	completed, err := config.Complete()
	if err != nil {
		return err
	}

	if err := CreateControllers(completed); err != nil {
		return err
	}

	return completed.Manager.Start(ctx)
}

// CreateControllers registers the controller of the remediation stage with
// the manager.
func CreateControllers(config CompletedConfig) error {
	reconciler := controller.NewReconciler(config.Store, config.Policies, config.Requests, config.Validations,
		config.Manager.GetAPIReader())
	if err := reconciler.SetupWithManager(config.Manager); err != nil {
		return fmt.Errorf("failed to set up the %s controller: %w", controller.Name, err)
	}

	return nil
}
