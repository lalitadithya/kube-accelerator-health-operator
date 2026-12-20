package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// DrainerControllerOptions holds the options of the drainer.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type DrainerControllerOptions struct {
	*config.DrainerControllerConfiguration
}

// newDrainerControllerOptions returns the defaults: 5 calls for a node with one evictable pod give 100 nodes a second.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newDrainerControllerOptions() *DrainerControllerOptions {
	return &DrainerControllerOptions{&config.DrainerControllerConfiguration{
		Client:               config.ClientConfiguration{QPS: 500, Burst: 1000},
		ConcurrentReconciles: 1,
	}}
}

// AddFlags adds the flags of the drainer to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *DrainerControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Drainer, &o.Client, &o.ConcurrentReconciles)
	fs.StringVar(&o.DeviceConfig, "device-config", o.DeviceConfig,
		"Set the JSON file of the device kinds of the pod device mapper.")
}

// ApplyTo fills cfg with the options.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.ApplyTo
func (o *DrainerControllerOptions) ApplyTo(cfg *config.DrainerControllerConfiguration) error {
	*cfg = *o.DrainerControllerConfiguration

	return nil
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *DrainerControllerOptions) Validate() []error {
	return validateController(Drainer, o.Client, &o.ConcurrentReconciles)
}
