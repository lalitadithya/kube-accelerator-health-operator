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
		errs = append(errs, errors.New("--service-account-namespace is required outside a pod with "+
			"--use-service-account-credentials"))
	}

	errs = append(errs, o.validateAPIServer()...)
	errs = append(errs, validateBindAddress("--metrics-bind-address", o.MetricsBindAddress)...)
	errs = append(errs, validateBindAddress("--health-probe-bind-address", o.HealthProbeBindAddress)...)

	errs = append(errs, o.Quarantine.Validate()...)
	errs = append(errs, o.Drainer.Validate()...)
	errs = append(errs, o.LogCollector.Validate()...)
	errs = append(errs, o.Remediation.Validate()...)
	errs = append(errs, o.Validation.Validate()...)
	errs = append(errs, o.NewNode.Validate()...)
	errs = append(errs, o.NewNodeGate.Validate()...)
	errs = append(errs, o.Preflight.Validate()...)
	errs = append(errs, o.Incident.Validate()...)

	if o.IsControllerEnabled(Drainer) {
		errs = append(errs, validateNamespace("--drain-request-namespace", o.Drainer.Namespace)...)
	}

	if o.IsControllerEnabled(LogCollector) {
		if o.LogCollector.PodFile == "" {
			errs = append(errs, errors.New("--log-collector-pod-file is required with the logcollector controller"))
		}

		errs = append(errs, validateNamespace("--log-collector-namespace", o.LogCollector.Namespace)...)
	}

	if o.IsControllerEnabled(Validation) {
		errs = append(errs, validateNamespace("--test-namespace", o.Validation.TestNamespace)...)
	}

	return append(errs, o.validateLeaderElection()...)
}

// validateAPIServer checks that --apiserver-url and --apiserver-ca-file come with --incidents-from-apiserver only.
func (o CompletedOptions) validateAPIServer() []error {
	var errs []error

	flags := []struct {
		name  string
		value string
	}{
		{name: "--apiserver-url", value: o.APIServerURL},
		{name: "--apiserver-ca-file", value: o.APIServerCAFile},
	}

	for _, flag := range flags {
		missing := o.IncidentsFromAPIServer && flag.value == ""
		if missing {
			errs = append(errs, fmt.Errorf("%s is required with --incidents-from-apiserver", flag.name))
		}

		unused := !o.IncidentsFromAPIServer && flag.value != ""
		if unused {
			errs = append(errs, fmt.Errorf("%s needs --incidents-from-apiserver", flag.name))
		}
	}

	return errs
}

// validateControllers checks that --controllers names controllers, runs one, and runs the quarantine with its stages.
// Kubernetes: k8s.io/controller-manager/options/generic.go: GenericControllerManagerConfigurationOptions.Validate
func (o CompletedOptions) validateControllers() []error {
	var errs []error

	for _, controller := range o.Controllers {
		name := strings.TrimPrefix(controller, "-")

		unknownName := controller != "*" && !slices.Contains(ControllerNames, name)
		if unknownName {
			errs = append(errs, fmt.Errorf("--controllers: %q is not a controller", name))
		}
	}

	if len(errs) == 0 && len(o.EnabledControllers()) == 0 {
		errs = append(errs, fmt.Errorf("--controllers %q runs no controller", strings.Join(o.Controllers, ",")))
	}

	quarantineOff := !o.IsControllerEnabled(Quarantine)

	for _, name := range []string{Drainer, LogCollector, Remediation} {
		needsQuarantine := quarantineOff && o.IsControllerEnabled(name)
		if needsQuarantine {
			errs = append(errs, fmt.Errorf("--controllers: the %s controller needs the quarantine controller", name))
		}
	}

	return errs
}

// validateNamespace checks the namespace of flag: it is required outside a pod, and it is a namespace name.
func validateNamespace(flag, namespace string) []error {
	if namespace == "" {
		return []error{fmt.Errorf("%s is required outside a pod", flag)}
	}

	if msgs := validation.IsDNS1123Label(namespace); len(msgs) != 0 {
		return []error{fmt.Errorf("%s %q is not a namespace name: %s", flag, namespace, strings.Join(msgs, ", "))}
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
		errs = append(errs, errors.New("--leader-elect-resource-namespace is required outside a pod with --leader-elect"))
		leaderElection.ResourceNamespace = "reported"
	}

	fieldErrs := componentbasevalidation.ValidateLeaderElectionConfiguration(
		&leaderElection,
		field.NewPath("leaderElection"),
	)
	for _, err := range fieldErrs {
		errs = append(errs, err)
	}

	if leaderElection.ResourceLock != resourcelock.LeasesResourceLock {
		errs = append(errs, fmt.Errorf(
			"--leader-elect-resource-lock must be %s, got %q",
			resourcelock.LeasesResourceLock,
			leaderElection.ResourceLock,
		))
	}

	return errs
}

// validateBindAddress checks that address is a host:port, or 0, which disables the endpoint.
func validateBindAddress(flag, address string) []error {
	if address == "0" {
		return nil
	}

	if _, _, err := net.SplitHostPort(address); err != nil {
		return []error{fmt.Errorf("failed to parse %s as host:port or 0: %w", flag, err)}
	}

	return nil
}
