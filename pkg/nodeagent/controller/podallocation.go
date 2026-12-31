package controller

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// podAllocation holds the devices of one pod that the mapper records: device-plugin IDs, and DRA devices.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: podAllocation
type podAllocation struct {
	// devices maps each resource name to the device-plugin IDs of the pod.
	devices map[string][]string
	// draDevices are the DRA devices of the pod.
	draDevices []draDevice
}

// addDevicePluginIDs records the IDs of the resource, without their replica suffix.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: podAllocation.addDevicePluginIDs
func (allocation *podAllocation) addDevicePluginIDs(filter deviceFilter, resourceName string, ids []string) {
	for _, id := range ids {
		allocation.devices[resourceName] = append(allocation.devices[resourceName], filter.deviceID(resourceName, id))
	}
}

// annotation returns the device annotation of the pod, or nil for no device of a kind or a DRA device with no value.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: podAllocation.annotation
func (allocation *podAllocation) annotation(
	ctx context.Context,
	resolved map[draDevice]string,
) *devices.DeviceAnnotation {
	if len(allocation.devices) == 0 && len(allocation.draDevices) == 0 {
		return nil
	}

	logger := klog.FromContext(ctx)
	annotation := &devices.DeviceAnnotation{Devices: allocation.devices}

	for _, device := range allocation.draDevices {
		value, ok := resolved[device]
		if !ok {
			logger.V(2).Info("DRA device has no value yet; the pod gets no device annotation until it resolves",
				"driver", device.driver,
				"pool", device.pool,
				"device", device.name)

			return nil
		}

		annotation.Devices[device.driver] = append(annotation.Devices[device.driver], value)
	}

	sortAndRemoveDuplicateDevices(annotation)

	return annotation
}
