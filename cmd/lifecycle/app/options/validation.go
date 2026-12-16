package options

import (
	"errors"
	"fmt"
	"net"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	componentbasevalidation "k8s.io/component-base/config/validation"
)

// Validate checks the options and returns every error that it finds.
func (o CompletedOptions) Validate() []error {
	var errs []error

	if o.KubeAPIQPS <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-qps must be positive, got %v", o.KubeAPIQPS))
	}

	if o.KubeAPIBurst <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-burst must be positive, got %d", o.KubeAPIBurst))
	}

	errs = append(errs, o.validateTestNamespace()...)
	errs = append(errs, validateBindAddress("--metrics-bind-address", o.MetricsBindAddress)...)
	errs = append(errs, validateBindAddress("--health-probe-bind-address", o.HealthProbeBindAddress)...)
	errs = append(errs, o.WebhookServing.Validate()...)

	return append(errs, o.validateLeaderElection()...)
}

// validateTestNamespace checks the namespace of the resources of the tests.
// Outside a pod, nothing sets it.
func (o CompletedOptions) validateTestNamespace() []error {
	if o.TestNamespace == "" {
		return []error{errors.New("--test-namespace is required outside a pod")}
	}

	if msgs := validation.IsDNS1123Label(o.TestNamespace); len(msgs) != 0 {
		return []error{fmt.Errorf("--test-namespace %q is not a namespace name: %s", o.TestNamespace,
			strings.Join(msgs, ", "))}
	}

	return nil
}

// validateLeaderElection checks the leader election as the core components do.
// Outside a pod, nothing sets the namespace of the lease.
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

// validateBindAddress checks that address is a host:port, or 0, which disables
// the endpoint.
func validateBindAddress(flag, address string) []error {
	if address == "0" {
		return nil
	}

	if _, _, err := net.SplitHostPort(address); err != nil {
		return []error{fmt.Errorf("%s must be host:port or 0, got %q: %w", flag, address, err)}
	}

	return nil
}
