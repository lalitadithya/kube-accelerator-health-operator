package options

import (
	"fmt"
	"time"

	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// TTLControllerOptions holds the options of the TTL controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type TTLControllerOptions struct {
	*config.TTLControllerConfiguration
}

// newTTLControllerOptions returns the defaults: 2 calls for each Incident at 200 QPS, and a TTL of 14 days.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
// NVSentinel: janitor/main.go: parseFlags
func newTTLControllerOptions() *TTLControllerOptions {
	return &TTLControllerOptions{&config.TTLControllerConfiguration{
		Client:               config.ClientConfiguration{QPS: 200, Burst: 400},
		ConcurrentReconciles: 1,
		IncidentTTL:          14 * 24 * time.Hour,
	}}
}

// AddFlags adds the flags of the TTL controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *TTLControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, TTL, &o.Client, &o.ConcurrentReconciles)
	fs.DurationVar(&o.IncidentTTL, "incident-ttl", o.IncidentTTL,
		"Set the time with no activity after which the TTL controller deletes an Incident that is not paused.")
}

// ApplyTo fills cfg with the options.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.ApplyTo
func (o *TTLControllerOptions) ApplyTo(cfg *config.TTLControllerConfiguration) error {
	*cfg = *o.TTLControllerConfiguration

	return nil
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *TTLControllerOptions) Validate() []error {
	errs := validateController(TTL, o.Client, &o.ConcurrentReconciles)

	if o.IncidentTTL < minIncidentTTL {
		errs = append(errs, fmt.Errorf("--incident-ttl must be at least %s, got %s", minIncidentTTL, o.IncidentTTL))
	}

	return errs
}

// minIncidentTTL is the shortest --incident-ttl. A shorter TTL can delete an Incident before the stages act on it.
// NVSentinel: janitor/pkg/ttl/nodehealth.go: minIdleTime
const minIncidentTTL = time.Minute
