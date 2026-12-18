package options

import (
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	componentbasevalidation "k8s.io/component-base/config/validation"
)

// minIncidentTTL is the shortest --incident-ttl. A shorter TTL can delete an Incident before the stages act on it.
// NVSentinel: janitor/pkg/ttl/nodehealth.go: minIdleTime
const minIncidentTTL = time.Minute

// Validate checks the options and returns every error that it finds.
func (o CompletedOptions) Validate() []error {
	errs := o.validateController()

	if o.KubeAPIQPS <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-qps must be positive, got %v", o.KubeAPIQPS))
	}

	if o.KubeAPIBurst <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-burst must be positive, got %d", o.KubeAPIBurst))
	}

	errs = append(errs, validateBindAddress("--metrics-bind-address", o.MetricsBindAddress)...)
	errs = append(errs, validateBindAddress("--health-probe-bind-address", o.HealthProbeBindAddress)...)

	switch o.Controller() {
	case Lifecycle:
		errs = append(errs, o.validateTestNamespace()...)
	case TTL:
		if o.TTL.IncidentTTL < minIncidentTTL {
			errs = append(errs, fmt.Errorf("--incident-ttl must be at least %s, got %s", minIncidentTTL,
				o.TTL.IncidentTTL))
		}
	}

	return append(errs, o.validateLeaderElection()...)
}

// validateController checks --controller: exactly one name of ControllerNames. It also refuses each flag of a
// controller that does not run, so that a wrong value of the chart stops the start.
func (o CompletedOptions) validateController() []error {
	var errs []error

	switch {
	case len(o.Controllers) == 0:
		return []error{fmt.Errorf("--controller is required: one of %s", strings.Join(ControllerNames, ", "))}
	case len(o.Controllers) > 1:
		errs = append(errs, fmt.Errorf("--controller takes exactly one controller, got %d: %s", len(o.Controllers),
			strings.Join(o.Controllers, ", ")))
	case !slices.Contains(ControllerNames, o.Controllers[0]):
		errs = append(errs, fmt.Errorf("--controller %q is not a controller: use one of %s", o.Controllers[0],
			strings.Join(ControllerNames, ", ")))
	}

	for _, name := range ControllerNames {
		fs, ok := o.controllerFlags[name]
		if !ok || name == o.Controller() {
			continue
		}

		fs.VisitAll(func(f *pflag.Flag) {
			if f.Changed {
				errs = append(errs, fmt.Errorf("--%s is a flag of the controller %s, which this process does not run",
					f.Name, name))
			}
		})
	}

	return errs
}

// validateTestNamespace checks the namespace of the resources of the tests of the lifecycle controller. Outside a
// pod, nothing sets it.
func (o CompletedOptions) validateTestNamespace() []error {
	if o.Lifecycle.TestNamespace == "" {
		return []error{errors.New("--test-namespace is required outside a pod")}
	}

	if msgs := validation.IsDNS1123Label(o.Lifecycle.TestNamespace); len(msgs) != 0 {
		return []error{fmt.Errorf("--test-namespace %q is not a namespace name: %s", o.Lifecycle.TestNamespace,
			strings.Join(msgs, ", "))}
	}

	return nil
}

// validateLeaderElection checks the leader election as the core components do. Outside a pod, nothing sets the
// namespace of the lease, and with no valid --controller, nothing names it.
func (o CompletedOptions) validateLeaderElection() []error {
	if !o.LeaderElection.LeaderElect {
		return nil
	}

	var errs []error

	leaderElection := o.LeaderElection
	if leaderElection.ResourceNamespace == "" {
		errs = append(errs, errors.New("--leader-elect-resource-namespace is required outside a pod, "+
			"unless --leader-elect=false"))
		leaderElection.ResourceNamespace = "reported"
	}

	if leaderElection.ResourceName == "" {
		// validateController reports that the name is empty.
		leaderElection.ResourceName = "reported"
	}

	for _, err := range componentbasevalidation.ValidateLeaderElectionConfiguration(&leaderElection,
		field.NewPath("leaderElection")) {
		errs = append(errs, err)
	}

	if leaderElection.ResourceLock != resourcelock.LeasesResourceLock {
		errs = append(errs, fmt.Errorf("--leader-elect-resource-lock must be %s, got %q",
			resourcelock.LeasesResourceLock, leaderElection.ResourceLock))
	}

	return errs
}

// validateBindAddress checks that address is a host:port, or 0, which disables the endpoint.
func validateBindAddress(flag, address string) []error {
	if address == "0" {
		return nil
	}

	if _, _, err := net.SplitHostPort(address); err != nil {
		return []error{fmt.Errorf("%s must be host:port or 0, got %q: %w", flag, address, err)}
	}

	return nil
}
