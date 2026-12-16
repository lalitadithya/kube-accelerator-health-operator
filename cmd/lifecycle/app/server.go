// Package app makes the command of the lifecycle controller. It connects the
// options, the configuration and the controller-runtime manager.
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

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/lifecycle/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/newnode"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
)

// NewLifecycleCommand returns the command of the lifecycle controller, with
// the default options.
func NewLifecycleCommand() *cobra.Command {
	o := options.NewOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "lifecycle",
		Long: `The lifecycle controller is the lifecycle stage of the accelerator health
pipeline. It merges the lifecycle-manager and the preflight of NVSentinel.

It runs the tests of the ValidationRequests, each test on one node at a time,
and records their results. It reads the ValidationTests once, when it starts.
It only logs the new Nodes and the pods of the gangs. Its webhook server serves
the preflight webhook, which admits each pod with no change.`,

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

// Run runs the lifecycle controller until ctx ends. It returns nil after a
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

	if err := CreateControllers(ctx, completed); err != nil {
		return err
	}

	return completed.Manager.Start(ctx)
}

// CreateControllers registers the controllers of the lifecycle stage with the
// manager: the validation controller, which runs the tests of the
// ValidationRequests, the new node controller, and the gang controller of the
// preflight checks. It registers the preflight webhook on the webhook server,
// when there is one.
func CreateControllers(ctx context.Context, config CompletedConfig) error {
	mgr := config.Manager

	if err := validation.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), config.TestCache, mgr.GetScheme(),
		config.Tests, config.Options.TestNamespace).SetupWithManager(ctx, mgr); err != nil {
		return fmt.Errorf("failed to set up the %s controller: %w", validation.Name, err)
	}

	if err := newnode.NewReconciler(config.Manager.GetClient()).SetupWithManager(config.Manager); err != nil {
		return fmt.Errorf("failed to set up the %s controller: %w", newnode.Name, err)
	}

	if err := gang.NewReconciler(config.Manager.GetClient()).SetupWithManager(config.Manager); err != nil {
		return fmt.Errorf("failed to set up the %s controller: %w", gang.Name, err)
	}

	if config.WebhookServer != nil {
		// GetWebhookServer adds the server to the manager.
		preflight.NewWebhook().Register(config.Manager.GetWebhookServer())
	}

	return nil
}
