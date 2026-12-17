// Package devices holds the device kinds of the pod device mapper, and the device annotation that the mapper writes
// on a pod. A partial drain reads them to find the pods of a failed device. It ports partial_remediation.go and
// pod_device_annotation.go of the NVSentinel data models. The kind of a device in an Incident, such as GPU, replaces
// the entity type of a health event, such as GPU_UUID. The Incident gives the scope of a recovery, so a kind has no
// scoped actions.
package devices

// NVSentinel: data-models/pkg/model/pod_device_annotation.go

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
)

// PodDeviceAnnotationName is the annotation in which the pod device mapper lists the devices of a pod.
// NVSentinel: data-models/pkg/model/pod_device_annotation.go: PodDeviceAnnotationName
const PodDeviceAnnotationName = "dgxc.nvidia.com/devices"

// DeviceAnnotation is the value of the annotation: the devices of the pod, by the resource name of a device plugin or
// the name of a DRA driver.
// NVSentinel: data-models/pkg/model/pod_device_annotation.go: DeviceAnnotation
type DeviceAnnotation struct {
	Devices map[string][]string `json:"devices"`
}

// Kinds maps the kind of a device in an Incident, such as GPU, to the entries of the kind. It is
// partialRemediationEntityTypes in the configuration of the pod device mapper.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityTypes
type Kinds map[string]Kind

// Kind lists the entries through which a pod gets a device of one kind.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType
type Kind struct {
	// Devices are the entries of the kind.
	Devices []Device `json:"devices"`
}

// Device is one entry of a kind: a device-plugin entry sets ResourceNames, and a DRA entry sets Driver, DeviceClasses
// and EntityValueAttribute.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationDevice
type Device struct {
	// ResourceNames are the exact resource names that pods request, such as nvidia.com/gpu.
	ResourceNames []string `json:"resourceNames"`
	// ReplicaSeparator, for a device-plugin entry, separates the device ID from a replica suffix that the plugin adds
	// when it shares one device. The pod device mapper records only the part before its first occurrence.
	ReplicaSeparator string `json:"replicaSeparator"`
	// Driver is the name that the kubelet reports for an allocated DRA device.
	Driver string `json:"driver"`
	// DeviceClasses are the DeviceClass names that pods use in their claims.
	DeviceClasses []string `json:"deviceClasses"`
	// EntityValueAttribute names the ResourceSlice attribute whose value identifies the device in an Incident.
	EntityValueAttribute string `json:"entityValueAttribute"`
}

// Load reads the device kinds from the JSON file at path, and validates them. The Helm chart renders the file from the
// configuration of the pod device mapper. An empty path gives no kind.
// NVSentinel: pod-device-mapper/pkg/config/config.go: LoadPartialRemediationEntityTypes
func Load(path string) (Kinds, error) {
	if path == "" {
		return Kinds{}, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read the device kinds: %w", err)
	}

	kinds := Kinds{}
	if err := json.Unmarshal(data, &kinds); err != nil {
		return nil, fmt.Errorf("failed to parse the device kinds in %s: %w", path, err)
	}

	if err := kinds.Validate(); err != nil {
		return nil, fmt.Errorf("the device kinds in %s are not correct: %w", path, err)
	}

	return kinds, nil
}

// Validate reports every entry that a drain cannot use. It does not check the conflicts between entries.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityTypes.Validate
func (t Kinds) Validate() error {
	var errs []error

	for _, name := range t.sortedNames() {
		if name == "" {
			errs = append(errs, errors.New("a device kind has an empty name"))
			continue
		}

		kind := t[name]

		if len(kind.Devices) == 0 {
			errs = append(errs, fmt.Errorf("device kind %s has no devices", name))
		}

		for i, device := range kind.Devices {
			if err := device.validate(); err != nil {
				errs = append(errs, fmt.Errorf("device kind %s, devices[%d]: %w", name, i, err))
			}
		}
	}

	return errors.Join(errs...)
}

// Names returns the sorted names of the kinds.
func (t Kinds) Names() []string {
	return t.sortedNames()
}

// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityTypes.sortedNames
func (t Kinds) sortedNames() []string {
	names := make([]string, 0, len(t))
	for name := range t {
		names = append(names, name)
	}

	sort.Strings(names)

	return names
}

// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationDevice.validate
func (d Device) validate() error {
	isDevicePlugin := len(d.ResourceNames) > 0
	isDRA := d.Driver != "" || len(d.DeviceClasses) > 0 || d.EntityValueAttribute != ""

	switch {
	case isDevicePlugin && isDRA:
		return errors.New("an entry sets either resourceNames, or driver, deviceClasses and " +
			"entityValueAttribute, not both")
	case isDevicePlugin:
		return validateNames("resourceNames", d.ResourceNames)
	case isDRA && d.ReplicaSeparator != "":
		return errors.New("replicaSeparator applies only to an entry with resourceNames")
	case isDRA:
		return d.validateDRA()
	default:
		return errors.New("an entry needs resourceNames, or driver, deviceClasses and entityValueAttribute")
	}
}

// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationDevice.validateDRA
func (d Device) validateDRA() error {
	if d.Driver == "" || len(d.DeviceClasses) == 0 || d.EntityValueAttribute == "" {
		return errors.New("a DRA entry needs driver, deviceClasses and entityValueAttribute")
	}

	return validateNames("deviceClasses", d.DeviceClasses)
}

// NVSentinel: data-models/pkg/model/partial_remediation.go: validateNames
func validateNames(field string, names []string) error {
	if slices.Contains(names, "") {
		return fmt.Errorf("%s has an empty name", field)
	}

	return nil
}

// ResourceNames returns the device-plugin resource names of the kind.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.ResourceNames
func (e Kind) ResourceNames() []string {
	var names []string
	for _, device := range e.Devices {
		names = append(names, device.ResourceNames...)
	}

	return names
}

// DeviceClasses returns the DRA DeviceClass names of the kind.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.DeviceClasses
func (e Kind) DeviceClasses() []string {
	var classes []string
	for _, device := range e.Devices {
		classes = append(classes, device.DeviceClasses...)
	}

	return classes
}

// Drivers returns the DRA driver names of the kind.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.Drivers
func (e Kind) Drivers() []string {
	var drivers []string

	for _, device := range e.Devices {
		if device.Driver != "" {
			drivers = append(drivers, device.Driver)
		}
	}

	return drivers
}

// DriverForDeviceClass returns the driver of the entry that lists the DeviceClass.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.DriverForDeviceClass
func (e Kind) DriverForDeviceClass(deviceClass string) (string, bool) {
	for _, device := range e.Devices {
		if device.Driver != "" && slices.Contains(device.DeviceClasses, deviceClass) {
			return device.Driver, true
		}
	}

	return "", false
}

// AnnotationKeys returns the names under which the pod device annotation lists devices of the kind: its resource
// names and its DRA driver names.
// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType.AnnotationKeys
func (e Kind) AnnotationKeys() []string {
	return append(e.ResourceNames(), e.Drivers()...)
}
