// Package app makes the command of the revalidation controller. It connects
// the options, the configuration and the controller-runtime manager.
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

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/revalidation/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
)

// NewRevalidationCommand returns the command of the revalidation controller,
// with the default options.
func NewRevalidationCommand() *cobra.Command {
	o := options.NewOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "revalidation",
		Long: `The revalidation controller is the revalidation stage of the accelerator
health pipeline. While the quarantine holds a node, it keeps the tests of the
revalidation section of the rule of the PipelinePolicies that decides for the
failures of the node. It reads the PipelinePolicies once, when it starts. It
does not start when a rule does not compile.

When the failures of a node are resolved after a full drain, it creates a
ValidationRequest that runs the tests on the node. It records each
revalidation in the status of the Incident.`,

		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()

			fs := cmd.Flags()

			// The logging configuration applies first, so that
			// [cliflag.PrintFlags] logs the flags with the final configuration.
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

// Run runs the revalidation controller until ctx ends. It returns nil after a
// clean shutdown.
func Run(ctx context.Context, opts options.CompletedOptions) error {
	// These first log lines help to find the cause of a problem.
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

// CreateControllers registers the controller of the revalidation stage with
// the manager.
func CreateControllers(config CompletedConfig) error {
	reconciler := controller.NewReconciler(config.Store, config.Policies, config.Validations,
		config.Manager.GetAPIReader())
	if err := reconciler.SetupWithManager(config.Manager); err != nil {
		return fmt.Errorf("failed to set up the %s controller: %w", controller.Name, err)
	}

	return nil
}
