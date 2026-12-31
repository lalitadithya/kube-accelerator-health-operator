package controller

import (
	"strings"
)

// deviceFilter holds the devices that the mapper records: device-plugin resource names, and DRA drivers.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: deviceFilter
type deviceFilter struct {
	// resourceNames are the device-plugin resource names that the mapper records.
	resourceNames map[string]bool
	// attributeByDriver maps each DRA driver to the ResourceSlice attribute whose value identifies a device.
	attributeByDriver map[string]string
	// separatorByResource holds the replica separator of each resource name that has one.
	separatorByResource map[string]string
}

// deviceID returns the part of the device-plugin ID before the replica separator of the resource, or the whole ID.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: deviceFilter.deviceID
func (filter deviceFilter) deviceID(resourceName, id string) string {
	separator := filter.separatorByResource[resourceName]
	if separator == "" {
		return id
	}

	device, _, _ := strings.Cut(id, separator)

	return device
}
