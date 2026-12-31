package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// PreflightControllerOptions holds the options of the preflight controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type PreflightControllerOptions struct {
	*config.PreflightControllerConfiguration
}

// newPreflightControllerOptions returns the defaults: 2 calls for each gang at 200 QPS give 100 gangs a second.
func newPreflightControllerOptions() *PreflightControllerOptions {
	return &PreflightControllerOptions{
		PreflightControllerConfiguration: &config.PreflightControllerConfiguration{
			Client:               config.ClientConfiguration{QPS: 200, Burst: 400},
			ConcurrentReconciles: defaultConcurrentReconciles,
		},
	}
}

// AddFlags adds the flags of the preflight controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *PreflightControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, sharedtypes.PreflightController, &o.Client, &o.ConcurrentReconciles)
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *PreflightControllerOptions) Validate() []error {
	return validateController(sharedtypes.PreflightController, o.Client, &o.ConcurrentReconciles)
}
