package options

import (
	"fmt"
	"time"

	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// IncidentControllerOptions holds the options of the incident controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type IncidentControllerOptions struct {
	*config.IncidentControllerConfiguration
}

// newIncidentControllerOptions returns the defaults: 2 calls for each Incident at 200 QPS, and a TTL of 14 days.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
// NVSentinel: janitor/main.go: parseFlags
func newIncidentControllerOptions() *IncidentControllerOptions {
	return &IncidentControllerOptions{
		IncidentControllerConfiguration: &config.IncidentControllerConfiguration{
			Client:               config.ClientConfiguration{QPS: 200, Burst: 400},
			ConcurrentReconciles: defaultConcurrentReconciles,
			IncidentTTL:          14 * 24 * time.Hour,
		},
	}
}

// AddFlags adds the flags of the incident controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *IncidentControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Incident, &o.Client, &o.ConcurrentReconciles)
	fs.DurationVar(
		&o.IncidentTTL,
		"incident-ttl",
		o.IncidentTTL,
		"Set the time with no activity before the delete of an Incident whose response is not paused.",
	)
	fs.BoolVar(
		&o.NodeConditions,
		"incident-node-conditions",
		o.NodeConditions,
		"Write a condition for each entry type of an Incident to its Node.",
	)
	fs.BoolVar(
		&o.NodeStateLabel,
		"incident-node-state-label",
		o.NodeStateLabel,
		"Write the state of the pipeline of an Incident to a label of its Node.",
	)
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *IncidentControllerOptions) Validate() []error {
	errs := validateController(Incident, o.Client, &o.ConcurrentReconciles)
	errs = append(errs, validateEvents(Incident, o.Client, 0)...)

	if o.IncidentTTL < minIncidentTTL {
		errs = append(errs, fmt.Errorf("--incident-ttl must be at least %s, got %s", minIncidentTTL, o.IncidentTTL))
	}

	return errs
}

// minIncidentTTL is the shortest --incident-ttl. A shorter TTL can delete an Incident before the stages act on it.
const minIncidentTTL = time.Minute
