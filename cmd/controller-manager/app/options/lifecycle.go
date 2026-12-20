package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// LifecycleControllerOptions holds the options of the lifecycle controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type LifecycleControllerOptions struct {
	*config.LifecycleControllerConfiguration
}

// newLifecycleControllerOptions returns the defaults: 7 calls for each request at 700 QPS give 100 requests a second.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newLifecycleControllerOptions() *LifecycleControllerOptions {
	return &LifecycleControllerOptions{&config.LifecycleControllerConfiguration{
		Client: config.ClientConfiguration{QPS: 700, Burst: 1400},
	}}
}

// AddFlags adds the flags of the lifecycle controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *LifecycleControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Lifecycle, &o.Client, nil)
	fs.StringVar(&o.TestNamespace, "test-namespace", o.TestNamespace,
		"Set the namespace of the validation test resources; in a pod, the default is the namespace of the pod.")
}

// ApplyTo fills cfg with the options.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.ApplyTo
func (o *LifecycleControllerOptions) ApplyTo(cfg *config.LifecycleControllerConfiguration) error {
	*cfg = *o.LifecycleControllerConfiguration

	return nil
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *LifecycleControllerOptions) Validate() []error {
	return validateController(Lifecycle, o.Client, nil)
}
