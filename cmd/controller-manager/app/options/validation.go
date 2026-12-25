package options

import (
	"fmt"
	"time"

	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// ValidationControllerOptions holds the options of the validation controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type ValidationControllerOptions struct {
	*config.ValidationControllerConfiguration
}

// newValidationControllerOptions returns the defaults: 7 calls for each request at 700 QPS give 100 requests a second.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newValidationControllerOptions() *ValidationControllerOptions {
	return &ValidationControllerOptions{
		ValidationControllerConfiguration: &config.ValidationControllerConfiguration{
			Client:               config.ClientConfiguration{QPS: 700, Burst: 1400},
			ConcurrentReconciles: defaultConcurrentReconciles,
			TestCheckPeriod:      time.Minute,
		},
	}
}

// AddFlags adds the flags of the validation controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *ValidationControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Validation, &o.Client, &o.ConcurrentReconciles)
	fs.StringVar(
		&o.TestNamespace,
		"test-namespace",
		o.TestNamespace,
		"Set the namespace of the validation test objects; in a pod, the default is the namespace of the pod.",
	)
	fs.DurationVar(
		&o.TestCheckPeriod,
		"test-check-period",
		o.TestCheckPeriod,
		"Set the time between two checks of a running validation test.",
	)
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *ValidationControllerOptions) Validate() []error {
	errs := validateController(Validation, o.Client, &o.ConcurrentReconciles)

	if o.TestCheckPeriod <= 0 {
		errs = append(errs, fmt.Errorf("--test-check-period must be more than 0s, got %s", o.TestCheckPeriod))
	}

	return errs
}
