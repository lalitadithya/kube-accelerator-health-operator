package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentevent"
)

// QuarantineControllerOptions holds the options of the quarantine controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type QuarantineControllerOptions struct {
	*config.QuarantineControllerConfiguration
}

// newQuarantineControllerOptions returns the defaults: 3 calls for each node at 300 QPS give 100 nodes a second.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newQuarantineControllerOptions() *QuarantineControllerOptions {
	return &QuarantineControllerOptions{
		QuarantineControllerConfiguration: &config.QuarantineControllerConfiguration{
			Client:               config.ClientConfiguration{QPS: 300, Burst: 600},
			ConcurrentReconciles: defaultConcurrentReconciles,
			NormalEventQPS:       incidentevent.DefaultNormalLimit,
		},
	}
}

// AddFlags adds the flags of the quarantine controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *QuarantineControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Quarantine, &o.Client, &o.ConcurrentReconciles)
	addEventFlag(fs, Quarantine, &o.NormalEventQPS)
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *QuarantineControllerOptions) Validate() []error {
	errs := validateController(Quarantine, o.Client, &o.ConcurrentReconciles)

	return append(errs, validateEvents(Quarantine, o.Client, o.NormalEventQPS)...)
}
