package options

import (
	"fmt"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"k8s.io/apimachinery/pkg/util/sets"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentevent"
)

// RemediationControllerOptions holds the options of the remediation controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type RemediationControllerOptions struct {
	*config.RemediationControllerConfiguration
}

// newRemediationControllerOptions returns the defaults: 5 calls for each node at 500 QPS, and a cool-down of 10m.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newRemediationControllerOptions() *RemediationControllerOptions {
	return &RemediationControllerOptions{
		RemediationControllerConfiguration: &config.RemediationControllerConfiguration{
			Client:               config.ClientConfiguration{QPS: 500, Burst: 1000},
			ConcurrentReconciles: defaultConcurrentReconciles,
			NormalEventQPS:       incidentevent.DefaultNormalLimit,
			CoolDown:             10 * time.Minute,
		},
	}
}

// AddFlags adds the flags of the remediation controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *RemediationControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Remediation, &o.Client, &o.ConcurrentReconciles)
	addEventFlag(fs, Remediation, &o.NormalEventQPS)
	fs.DurationVar(
		&o.CoolDown,
		"remediation-cool-down",
		o.CoolDown,
		"Set the longest wait for the impacts of an entity to resolve after the success of its RemediationRequest.",
	)
	fs.StringSliceVar(
		&o.ActionPriority,
		"remediation-action-priority",
		o.ActionPriority,
		"Set the order of the recovery actions of a merged ladder, as a comma-separated list.",
	)
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *RemediationControllerOptions) Validate() []error {
	errs := validateController(Remediation, o.Client, &o.ConcurrentReconciles)
	errs = append(errs, validateEvents(Remediation, o.Client, o.NormalEventQPS)...)

	if o.CoolDown <= 0 {
		errs = append(errs, fmt.Errorf("--remediation-cool-down must be positive, got %s", o.CoolDown))
	}

	listed := sets.New[string]()

	for _, action := range o.ActionPriority {
		if action == "" || listed.Has(action) {
			errs = append(errs, fmt.Errorf(
				"--remediation-action-priority must list each action once, with no empty action, got %q",
				strings.Join(o.ActionPriority, ","),
			))

			break
		}

		listed.Insert(action)
	}

	return errs
}
