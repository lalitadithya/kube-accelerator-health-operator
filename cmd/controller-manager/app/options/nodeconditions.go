package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// NodeConditionsControllerOptions holds the options of the node condition controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type NodeConditionsControllerOptions struct {
	*config.NodeConditionsControllerConfiguration
}

// newNodeConditionsControllerOptions returns the defaults: 2 calls for each node at 200 QPS give 100 nodes a second.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newNodeConditionsControllerOptions() *NodeConditionsControllerOptions {
	return &NodeConditionsControllerOptions{&config.NodeConditionsControllerConfiguration{
		Client:               config.ClientConfiguration{QPS: 200, Burst: 400},
		ConcurrentReconciles: 1,
	}}
}

// AddFlags adds the flags of the node condition controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *NodeConditionsControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, NodeConditions, &o.Client, &o.ConcurrentReconciles)
}

// ApplyTo fills cfg with the options.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.ApplyTo
func (o *NodeConditionsControllerOptions) ApplyTo(cfg *config.NodeConditionsControllerConfiguration) error {
	*cfg = *o.NodeConditionsControllerConfiguration

	return nil
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *NodeConditionsControllerOptions) Validate() []error {
	return validateController(NodeConditions, o.Client, &o.ConcurrentReconciles)
}
