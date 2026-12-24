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
	componentversion "k8s.io/component-base/version"
	"k8s.io/component-base/version/verflag"
	"k8s.io/klog/v2"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/node-agent/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/memlimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/signals"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// NewNodeAgentCommand returns the command of the node-agent, with the default options.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: NewControllerManagerCommand
func NewNodeAgentCommand() *cobra.Command {
	opts := options.NewOptions()
	ctx := signals.SetupSignalContext()

	cmd := &cobra.Command{
		Use: serviceName,
		Long: `The node-agent runs on each node. It reads the pods of the node and their
devices from the kubelet, and writes the devices of each pod to the annotation
accelerator-health.node.x-k8s.io/devices of the pod. It also relays the
incidents of the checks of its node from a unix socket to the apiserver.`,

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
				return fmt.Errorf("failed to run the node-agent: %w", err)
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

// Run runs the controller of the node-agent until ctx ends. It returns nil after a clean shutdown.
// NVSentinel: pod-device-mapper/main.go: main
func Run(ctx context.Context, opts options.CompletedOptions) error {
	logger := klog.Background().WithValues("module", serviceName)
	build := componentversion.Get()

	startValues := append(
		logfields.Unlogged(),
		"commit", build.GitCommit,
		"date", build.BuildDate,
		"goVersion", build.GoVersion,
		"node", opts.NodeName,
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

	config, err := NewConfig(opts, logger)
	if err != nil {
		return fmt.Errorf("failed to create the configuration: %w", err)
	}

	if err := config.PodDeviceMapper.SetupWithManager(config.Manager, config.Source); err != nil {
		return fmt.Errorf("failed to set up the pod device mapper: %w", err)
	}

	if err := config.Manager.Add(config.Relay); err != nil {
		return fmt.Errorf("failed to add the incident relay to the manager: %w", err)
	}

	logger.Info("Starting the pod device mapper", "kubelet", opts.KubeletHost, "kinds", opts.DeviceKinds.Names())

	if err := config.Manager.Start(ctx); err != nil {
		return fmt.Errorf("failed to run the manager: %w", err)
	}

	return nil
}
