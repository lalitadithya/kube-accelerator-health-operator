package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// IncidentControllerOptions holds the options of the incident controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type IncidentControllerOptions struct {
	*config.IncidentControllerConfiguration
}

// newIncidentControllerOptions returns the defaults: one write for each remediated node at 200 QPS.
func newIncidentControllerOptions() *IncidentControllerOptions {
	return &IncidentControllerOptions{&config.IncidentControllerConfiguration{
		Client:               config.ClientConfiguration{QPS: 200, Burst: 400},
		ConcurrentReconciles: 1,
	}}
}

// AddFlags adds the flags of the incident controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *IncidentControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Incident, &o.Client, &o.ConcurrentReconciles)
}

// ApplyTo fills cfg with the options.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.ApplyTo
func (o *IncidentControllerOptions) ApplyTo(cfg *config.IncidentControllerConfiguration) error {
	*cfg = *o.IncidentControllerConfiguration

	return nil
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *IncidentControllerOptions) Validate() []error {
	return validateController(Incident, o.Client, &o.ConcurrentReconciles)
}
