package options

import (
	"fmt"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// completedOptions is a private wrapper. It makes sure that Complete runs before Run.
type completedOptions struct {
	*Options

	// DeviceKinds are the device kinds of the DeviceConfiguration of --device-config.
	DeviceKinds incidentv1alpha1.DeviceKinds
}

// CompletedOptions is the Options after Complete.
type CompletedOptions struct {
	// Only this package can create the private pointer, so a CompletedOptions comes from Complete.
	*completedOptions
}

// Complete reads the device kinds of --device-config.
// NVSentinel: pod-device-mapper/main.go: loadMapperConfig
func (o *Options) Complete() (CompletedOptions, error) {
	kinds, err := devices.Load(o.DeviceConfig)
	if err != nil {
		return CompletedOptions{}, fmt.Errorf("failed to load --device-config: %w", err)
	}

	return CompletedOptions{completedOptions: &completedOptions{Options: o, DeviceKinds: kinds}}, nil
}
