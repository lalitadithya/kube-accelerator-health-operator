package v1alpha1

import (
	"slices"
	"sort"
)

// Names returns the sorted names of the kinds.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityTypes.sortedNames
func (t DeviceKinds) Names() []string {
	names := make([]string, 0, len(t))
	for name := range t {
		names = append(names, name)
	}

	sort.Strings(names)

	return names
}

// AllDevices returns one kind that holds the devices of every kind, for the checks that apply to each device.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityTypes.AllDevices
func (t DeviceKinds) AllDevices() DeviceKind {
	var all DeviceKind

	for _, name := range t.Names() {
		all.Devices = append(all.Devices, t[name].Devices...)
	}

	return all
}

// ResourceNames returns the device-plugin resource names of the kind.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.ResourceNames
func (e DeviceKind) ResourceNames() []string {
	var names []string
	for _, device := range e.Devices {
		names = append(names, device.ResourceNames...)
	}

	return names
}

// DeviceClasses returns the DRA DeviceClass names of the kind.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.DeviceClasses
func (e DeviceKind) DeviceClasses() []string {
	var classes []string
	for _, device := range e.Devices {
		classes = append(classes, device.DeviceClasses...)
	}

	return classes
}

// Drivers returns the DRA driver names of the kind.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.Drivers
func (e DeviceKind) Drivers() []string {
	var drivers []string

	for _, device := range e.Devices {
		if device.Driver != "" {
			drivers = append(drivers, device.Driver)
		}
	}

	return drivers
}

// DriverForDeviceClass returns the driver of the device source that lists the DeviceClass.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.DriverForDeviceClass
func (e DeviceKind) DriverForDeviceClass(deviceClass string) (string, bool) {
	for _, device := range e.Devices {
		if device.Driver != "" && slices.Contains(device.DeviceClasses, deviceClass) {
			return device.Driver, true
		}
	}

	return "", false
}

// AnnotationKeys returns the keys of the kind in the pod device annotation: its resource names and its driver names.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.AnnotationKeys
func (e DeviceKind) AnnotationKeys() []string {
	return append(e.ResourceNames(), e.Drivers()...)
}
