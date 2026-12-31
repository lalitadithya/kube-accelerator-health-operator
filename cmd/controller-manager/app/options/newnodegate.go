package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// NewNodeGateControllerOptions holds the options of the newnodegate controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type NewNodeGateControllerOptions struct {
	*config.NewNodeGateControllerConfiguration
}

// newNewNodeGateControllerOptions returns the defaults: 3 calls for each new Node at 300 QPS give 100 Nodes a second.
func newNewNodeGateControllerOptions() *NewNodeGateControllerOptions {
	return &NewNodeGateControllerOptions{
		NewNodeGateControllerConfiguration: &config.NewNodeGateControllerConfiguration{
			Client:               config.ClientConfiguration{QPS: 300, Burst: 600},
			ConcurrentReconciles: defaultConcurrentReconciles,
		},
	}
}

// AddFlags adds the flags of the newnodegate controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *NewNodeGateControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, sharedtypes.NewNodeGateController, &o.Client, &o.ConcurrentReconciles)
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *NewNodeGateControllerOptions) Validate() []error {
	return validateController(sharedtypes.NewNodeGateController, o.Client, &o.ConcurrentReconciles)
}
