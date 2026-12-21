package options

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// RemediationControllerOptions holds the options of the remediation controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type RemediationControllerOptions struct {
	*config.RemediationControllerConfiguration
}

// newRemediationControllerOptions returns the defaults: 5 calls for each node at 500 QPS, and a cool-down of 10m.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newRemediationControllerOptions() *RemediationControllerOptions {
	return &RemediationControllerOptions{&config.RemediationControllerConfiguration{
		Client:               config.ClientConfiguration{QPS: 500, Burst: 1000},
		ConcurrentReconciles: 1,
		CoolDown:             10 * time.Minute,
	}}
}

// AddFlags adds the flags of the remediation controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *RemediationControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Remediation, &o.Client, &o.ConcurrentReconciles)
	fs.DurationVar(&o.CoolDown, "remediation-cool-down", o.CoolDown,
		"Set the longest wait for a failure to resolve after the success of its RemediationRequest.")
	fs.StringSliceVar(&o.ActionPriority, "remediation-action-priority", o.ActionPriority,
		"Set the order of the recovery actions in the merged ladder of an entity, as a comma-separated list. "+
			"The actions that are not in the list come after it, in alphabetical order.")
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
	errs := validateController(Remediation, o.Client, &o.ConcurrentReconciles)

	if o.CoolDown <= 0 {
		errs = append(errs, fmt.Errorf("--remediation-cool-down must be positive, got %s", o.CoolDown))
	}

	for i, action := range o.ActionPriority {
		if action == "" || slices.Contains(o.ActionPriority[:i], action) {
			errs = append(errs, fmt.Errorf("--remediation-action-priority must list each action once, with no "+
				"empty action, got %q", strings.Join(o.ActionPriority, ",")))

			break
		}
	}

	return errs
}
