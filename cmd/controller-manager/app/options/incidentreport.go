package options

import (
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// IncidentReportControllerOptions holds the options of the incidentreport controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type IncidentReportControllerOptions struct {
	*config.IncidentReportControllerConfiguration
}

// newIncidentReportControllerOptions returns the defaults: one delete for each report, at 400 reports a second.
func newIncidentReportControllerOptions() *IncidentReportControllerOptions {
	return &IncidentReportControllerOptions{
		IncidentReportControllerConfiguration: &config.IncidentReportControllerConfiguration{
			Client:               config.ClientConfiguration{QPS: 400, Burst: 800},
			ConcurrentReconciles: defaultConcurrentReconciles,
		},
	}
}

// AddFlags adds the flags of the incidentreport controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *IncidentReportControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, sharedtypes.IncidentReportController, &o.Client, &o.ConcurrentReconciles)
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *IncidentReportControllerOptions) Validate() []error {
	return validateController(sharedtypes.IncidentReportController, o.Client, &o.ConcurrentReconciles)
}
