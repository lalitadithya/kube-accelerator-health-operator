package v1alpha1

import (
	"sort"
)

// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityTypes

// DeviceKinds maps the kind of a device in an Incident, such as gpu, to the ways that a pod gets a device of the kind.
type DeviceKinds map[string]DeviceKind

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
