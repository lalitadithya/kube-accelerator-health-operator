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
	componentversion "k8s.io/component-base/version"
	"k8s.io/component-base/version/verflag"
	"k8s.io/klog/v2"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/memlimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// NewControllerManagerCommand returns the command of the controller-manager, with the default options.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: NewControllerManagerCommand
func NewControllerManagerCommand() *cobra.Command {
	opts := options.NewOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: "controller-manager",
		Long: `The controller-manager runs the controllers of the accelerator health
pipeline in one process. --controllers selects the controllers. The replicas
elect a leader, and only the leader runs the controllers.`,

		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()

			fs := cmd.Flags()

			logfields.Set("version", productversion.Get())

			if err := logsapi.ValidateAndApply(opts.Logs, opts.FeatureGate); err != nil {
				return fmt.Errorf("failed to apply the log options: %w", err)
			}

			cliflag.PrintFlags(fs)

			completedOptions, err := opts.Complete()
			if err != nil {
				return fmt.Errorf("failed to complete the options: %w", err)
			}

			if errs := completedOptions.Validate(); len(errs) != 0 {
				return utilerrors.NewAggregate(errs)
			}

			if err := Run(ctx, completedOptions); err != nil {
				return fmt.Errorf("failed to run the controller-manager: %w", err)
			}

			return nil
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
	namedFlagSets := opts.Flags()
	verflag.AddFlags(namedFlagSets.FlagSet("global"))
	globalflag.AddGlobalFlags(namedFlagSets.FlagSet("global"), cmd.Name(), logs.SkipLoggingConfigurationFlags())

	for _, f := range namedFlagSets.FlagSets {
		fs.AddFlagSet(f)
	}

	cols, _, _ := term.TerminalSize(cmd.OutOrStdout())
	cliflag.SetUsageAndHelpFunc(cmd, namedFlagSets, cols)

	return cmd
}

// startManager runs the manager of config until ctx ends, and stops at once when an informer does not sync in timeout.
func startManager(ctx context.Context, config *Config, timeout time.Duration) error {
	startErr := make(chan error, 1)

	go func() {
		startErr <- config.Manager.Start(ctx)
	}()

	syncErr := make(chan error, 1)

	go func() {
		syncErr <- waitForInformers(ctx, config.Manager.GetCache(), config.Manager.GetScheme(), config.Informers, timeout)
	}()

	select {
	case err := <-startErr:
		return err
	case err := <-syncErr:
		if err != nil {
			return fmt.Errorf("failed to start the controllers: %w", err)
		}

		return <-startErr
	}
}

// Run runs the controllers of the process until ctx ends. It returns nil after a clean shutdown.
// NVSentinel: fault-quarantine/main.go: run
func Run(ctx context.Context, opts options.CompletedOptions) error {
	baseLogger := klog.Background()
	logger := baseLogger.WithValues("module", serviceName)
	build := componentversion.Get()
	startValues := append(
		logfields.Unlogged(),
		"commit", build.GitCommit,
		"date", build.BuildDate,
		"goVersion", build.GoVersion,
		"controllers", opts.EnabledControllers(),
	)
	logger.Info("Starting "+serviceName, startValues...)

	logger.Info("Golang settings",
		"GOGC", os.Getenv("GOGC"),
		"GOMAXPROCS", os.Getenv("GOMAXPROCS"),
		"GOTRACEBACK", os.Getenv("GOTRACEBACK"))

	ctrllog.SetLogger(logger)
	memlimit.Start(klog.NewContext(ctx, logger), memlimit.CgroupRoot, memlimit.Interval)
	registerMetrics()
	setFeatureFlags(opts)

	config, err := NewConfig(klog.NewContext(ctx, logger), opts, baseLogger)
	if err != nil {
		return fmt.Errorf("failed to create the configuration: %w", err)
	}

	for _, controller := range config.Controllers {
		controllerCtx := klog.NewContext(ctx, controllerLogger(baseLogger, controller.Name))
		if err := controller.Setup(controllerCtx, controller.Manager); err != nil {
			return fmt.Errorf("failed to set up controller %s: %w", controller.Name, err)
		}
	}

	logger.Info("Starting the controllers",
		"controllers", opts.EnabledControllers(),
		"lease", opts.LeaderElection.ResourceNamespace+"/"+opts.LeaderElection.ResourceName)

	runErr := startManager(ctx, config, opts.CacheSyncTimeout)
	if runErr != nil {
		runErr = fmt.Errorf("failed to run the manager: %w", runErr)
	}

	for _, controller := range config.Controllers {
		controller.StopEvents()
	}

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tracerShutdownTimeout)
	defer cancel()

	clientShutdownErr := config.ClientTracerProvider.Shutdown(shutdownCtx)
	if clientShutdownErr != nil {
		clientShutdownErr = fmt.Errorf("failed to shut down the tracer provider of the clients: %w", clientShutdownErr)
	}

	shutdownErr := config.TracerProvider.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		shutdownErr = fmt.Errorf("failed to shut down the tracer provider: %w", shutdownErr)
	}

	return utilerrors.NewAggregate([]error{runErr, clientShutdownErr, shutdownErr})
}
