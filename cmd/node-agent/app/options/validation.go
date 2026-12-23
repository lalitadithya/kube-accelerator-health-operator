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
		errs = append(errs, errors.New("--device-config is required: the node-agent records the devices of its kinds"))
	}

	if o.KubeletHost == "" {
		errs = append(errs, errors.New("--kubelet-host is required, such as the IP address of the node"))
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
		return []error{errors.New("--node-name is required: a device kind has a DRA entry, and the node-agent reads " +
			"the ResourceSlices of its node")}
	}

	return nil
}

// validateRelay checks the flags of the incident relay, which reports only for the node of --node-name.
func (o CompletedOptions) validateRelay() []error {
	var errs []error

	for _, flag := range []struct {
		name  string
		value string
	}{
		{"--node-name", o.NodeName},
		{"--incident-relay-socket", o.IncidentRelaySocket},
		{"--incident-service-ca-file", o.IncidentServiceCAFile},
		{"--incident-service-token-file", o.IncidentServiceTokenFile},
	} {
		if flag.value == "" {
			errs = append(errs, fmt.Errorf("%s is required: the incident relay needs it", flag.name))
		}
	}

	if host, port, err := net.SplitHostPort(o.IncidentServiceAddress); err != nil || host == "" || port == "" {
		errs = append(errs, fmt.Errorf("--incident-service-address must be host:port, the address of the incident "+
			"gRPC API, got %q", o.IncidentServiceAddress))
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
