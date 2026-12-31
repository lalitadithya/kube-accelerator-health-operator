package options

import (
	"fmt"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// Complete reads the device kinds of --device-config.
// NVSentinel: pod-device-mapper/main.go: loadMapperConfig
func (o *Options) Complete() (CompletedOptions, error) {
	kinds, err := devices.Load(o.DeviceConfig)
	if err != nil {
		return CompletedOptions{}, fmt.Errorf("failed to load --device-config: %w", err)
	}

	return CompletedOptions{completedOptions: &completedOptions{Options: o, DeviceKinds: kinds}}, nil
}
