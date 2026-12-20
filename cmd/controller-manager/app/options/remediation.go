package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// RemediationControllerOptions holds the options of the remediation controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type RemediationControllerOptions struct {
	*config.RemediationControllerConfiguration
}

// newRemediationControllerOptions returns the defaults: 5 calls for each node at 500 QPS give 100 nodes a second.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newRemediationControllerOptions() *RemediationControllerOptions {
	return &RemediationControllerOptions{&config.RemediationControllerConfiguration{
		Client:               config.ClientConfiguration{QPS: 500, Burst: 1000},
		ConcurrentReconciles: 1,
	}}
}

// AddFlags adds the flags of the remediation controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *RemediationControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Remediation, &o.Client, &o.ConcurrentReconciles)
}

// ApplyTo fills cfg with the options.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.ApplyTo
func (o *RemediationControllerOptions) ApplyTo(cfg *config.RemediationControllerConfiguration) error {
	*cfg = *o.RemediationControllerConfiguration

	return nil
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *RemediationControllerOptions) Validate() []error {
	return validateController(Remediation, o.Client, &o.ConcurrentReconciles)
}
