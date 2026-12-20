package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// RevalidationControllerOptions holds the options of the revalidation controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type RevalidationControllerOptions struct {
	*config.RevalidationControllerConfiguration
}

// newRevalidationControllerOptions returns the defaults: 5 calls for each node at 500 QPS give 100 nodes a second.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newRevalidationControllerOptions() *RevalidationControllerOptions {
	return &RevalidationControllerOptions{&config.RevalidationControllerConfiguration{
		Client:               config.ClientConfiguration{QPS: 500, Burst: 1000},
		ConcurrentReconciles: 1,
	}}
}

// AddFlags adds the flags of the revalidation controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *RevalidationControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Revalidation, &o.Client, &o.ConcurrentReconciles)
}

// ApplyTo fills cfg with the options.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.ApplyTo
func (o *RevalidationControllerOptions) ApplyTo(cfg *config.RevalidationControllerConfiguration) error {
	*cfg = *o.RevalidationControllerConfiguration

	return nil
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *RevalidationControllerOptions) Validate() []error {
	return validateController(Revalidation, o.Client, &o.ConcurrentReconciles)
}
