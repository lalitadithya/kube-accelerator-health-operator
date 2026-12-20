package options

import (
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	componentbasevalidation "k8s.io/component-base/config/validation"
)

// Validate checks the options and returns every error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/options.go: KubeControllerManagerOptions.Validate
func (o CompletedOptions) Validate() []error {
	errs := o.validateControllers()

	if o.KubeAPIQPS <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-qps must be positive, got %v", o.KubeAPIQPS))
	}

	if o.KubeAPIBurst <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-burst must be positive, got %d", o.KubeAPIBurst))
	}

	if o.UseServiceAccountCredentials && o.ServiceAccountNamespace == "" {
		errs = append(errs, errors.New("--service-account-namespace is required outside a pod, unless "+
			"--use-service-account-credentials=false"))
	}

	errs = append(errs, validateBindAddress("--metrics-bind-address", o.MetricsBindAddress)...)
	errs = append(errs, validateBindAddress("--health-probe-bind-address", o.HealthProbeBindAddress)...)

	for _, controllerErrs := range [][]error{o.Quarantine.Validate(), o.Drainer.Validate(), o.Remediation.Validate(),
		o.Revalidation.Validate(), o.Lifecycle.Validate(), o.TTL.Validate(), o.NodeConditions.Validate()} {
		errs = append(errs, controllerErrs...)
	}

	if o.IsControllerEnabled(Lifecycle) {
		errs = append(errs, o.validateTestNamespace()...)
	}

	return append(errs, o.validateLeaderElection()...)
}

// validateControllers checks that each entry of --controllers names a controller, and that one controller runs.
// Kubernetes: k8s.io/controller-manager/options/generic.go: GenericControllerManagerConfigurationOptions.Validate
func (o CompletedOptions) validateControllers() []error {
	var errs []error

	for _, controller := range o.Controllers {
		if name := strings.TrimPrefix(controller, "-"); controller != "*" && !slices.Contains(ControllerNames, name) {
			errs = append(errs, fmt.Errorf("--controllers: %q is not a controller: use one of %s", name,
				strings.Join(ControllerNames, ", ")))
		}
	}

	if len(errs) == 0 && len(o.EnabledControllers()) == 0 {
		errs = append(errs, fmt.Errorf("--controllers %q runs no controller", strings.Join(o.Controllers, ",")))
	}

	return errs
}

// validateTestNamespace checks the namespace of the resources of the tests of the lifecycle controller.
func (o CompletedOptions) validateTestNamespace() []error {
	namespace := o.Lifecycle.TestNamespace
	if namespace == "" {
		return []error{errors.New("--test-namespace is required outside a pod")}
	}

	if msgs := validation.IsDNS1123Label(namespace); len(msgs) != 0 {
		return []error{fmt.Errorf("--test-namespace %q is not a namespace name: %s", namespace,
			strings.Join(msgs, ", "))}
	}

	return nil
}

// validateLeaderElection checks the leader election as the core components do.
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
