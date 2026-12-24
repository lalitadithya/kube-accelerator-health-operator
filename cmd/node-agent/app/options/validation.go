package options

import (
	"errors"
	"fmt"
	"net"
)

// Validate checks the options and returns every error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/options.go: KubeControllerManagerOptions.Validate
func (o CompletedOptions) Validate() []error {
	var errs []error

	if o.KubeAPIQPS <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-qps must be positive, got %v", o.KubeAPIQPS))
	}

	if o.KubeAPIBurst <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-burst must be positive, got %d", o.KubeAPIBurst))
	}

	if o.DeviceConfig == "" {
		errs = append(errs, errors.New("--device-config is required"))
	}

	if o.KubeletHost == "" {
		errs = append(errs, errors.New("--kubelet-host is required"))
	}

	errs = append(errs, o.validateNodeName()...)
	errs = append(errs, o.validateRelay()...)
	errs = append(errs, validateBindAddress("--metrics-bind-address", o.MetricsBindAddress)...)

	return append(errs, validateBindAddress("--health-probe-bind-address", o.HealthProbeBindAddress)...)
}

// validateNodeName checks that --node-name is set when a device kind has a DRA entry, whose ResourceSlices it names.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: CheckNodeName
func (o CompletedOptions) validateNodeName() []error {
	if o.NodeName == "" && len(o.DeviceKinds.AllDevices().Drivers()) > 0 {
		return []error{errors.New("--node-name is required: a device kind has a DRA entry")}
	}

	return nil
}

// validateRelay checks the flags of the incident relay, which reports only for the node of --node-name.
func (o CompletedOptions) validateRelay() []error {
	var errs []error

	requiredFlags := []struct {
		name  string
		value string
	}{
		{"--node-name", o.NodeName},
		{"--incident-relay-socket", o.IncidentRelaySocket},
		{"--incident-service-ca-file", o.IncidentServiceCAFile},
		{"--incident-service-token-file", o.IncidentServiceTokenFile},
	}

	for _, flag := range requiredFlags {
		if flag.value == "" {
			errs = append(errs, fmt.Errorf("%s is required", flag.name))
		}
	}

	host, port, err := net.SplitHostPort(o.IncidentServiceAddress)
	isHostPort := err == nil && host != "" && port != ""

	if !isHostPort {
		errs = append(errs, fmt.Errorf("--incident-service-address must be host:port, got %q", o.IncidentServiceAddress))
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
