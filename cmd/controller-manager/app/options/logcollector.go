package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// LogCollectorControllerOptions holds the options of the logcollector controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type LogCollectorControllerOptions struct {
	*config.LogCollectorControllerConfiguration
}

// newLogCollectorControllerOptions returns the defaults: 3 calls for each node at 300 QPS give 100 nodes a second.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newLogCollectorControllerOptions() *LogCollectorControllerOptions {
	return &LogCollectorControllerOptions{
		LogCollectorControllerConfiguration: &config.LogCollectorControllerConfiguration{
			Client:               config.ClientConfiguration{QPS: 300, Burst: 600},
			ConcurrentReconciles: defaultConcurrentReconciles,
		},
	}
}

// AddFlags adds the flags of the logcollector controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *LogCollectorControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, sharedtypes.LogCollectorController, &o.Client, &o.ConcurrentReconciles)
	fs.StringVar(
		&o.PodFile,
		"log-collector-pod-file",
		o.PodFile,
		"Set the YAML file of the pod that collects the logs of a node: a v1 Pod.",
	)
	fs.StringVar(
		&o.Namespace,
		"log-collector-namespace",
		o.Namespace,
		"Set the namespace of the pods that collect the logs; in a pod, the default is the namespace of the pod.",
	)
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *LogCollectorControllerOptions) Validate() []error {
	errs := validateController(sharedtypes.LogCollectorController, o.Client, &o.ConcurrentReconciles)

	return errs
}
