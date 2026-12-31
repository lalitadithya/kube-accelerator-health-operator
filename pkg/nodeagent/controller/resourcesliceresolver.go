package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
)

// resourceSliceResolver reads the value that identifies a DRA device from the ResourceSlices of the node.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: resourceSliceResolver
type resourceSliceResolver struct {
	// clientset lists the ResourceSlices.
	clientset kubernetes.Interface
	// nodeName is the name of the node whose ResourceSlices the resolver lists.
	nodeName string
	// attributeByDriver maps each DRA driver to the ResourceSlice attribute whose value identifies a device.
	attributeByDriver map[string]string
	// values holds the value of each device that resolved, until the process stops.
	values map[draDevice]string
}

// resolve returns the value of each device that it finds, or the error of a failed list of ResourceSlices.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: resourceSliceResolver.resolve
func (r *resourceSliceResolver) resolve(ctx context.Context, draDevices []draDevice) (map[draDevice]string, error) {
	driversToList := map[string]bool{}

	for _, device := range draDevices {
		if _, ok := r.values[device]; !ok {
			driversToList[device.driver] = true
		}
	}

	var errs []error

	for _, driver := range slices.Sorted(maps.Keys(driversToList)) {
		if err := r.loadDriver(ctx, driver); err != nil {
			errs = append(errs, err)
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	resolved := make(map[draDevice]string, len(draDevices))

	for _, device := range draDevices {
		if value, ok := r.values[device]; ok {
			resolved[device] = value
		}
	}

	return resolved, nil
}

// loadDriver keeps the value of each device of the driver in the ResourceSlices of the node, from the cache of the API.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: resourceSliceResolver.loadDriver
func (r *resourceSliceResolver) loadDriver(ctx context.Context, driver string) error {
	fieldSelector := fields.AndSelectors(
		fields.OneTermEqualSelector(resourcev1.ResourceSliceSelectorNodeName, r.nodeName),
		fields.OneTermEqualSelector(resourcev1.ResourceSliceSelectorDriver, driver),
	)

	list, err := r.clientset.ResourceV1().
		ResourceSlices().
		List(ctx, metav1.ListOptions{FieldSelector: fieldSelector.String(), ResourceVersion: "0"})
	if err != nil {
		return fmt.Errorf("failed to list the ResourceSlices of driver %s on node %s: %w", driver, r.nodeName, err)
	}

	attribute := r.attributeByDriver[driver]

	for _, slice := range currentPoolSlices(list.Items) {
		for _, device := range slice.Spec.Devices {
			value, ok := attributeValue(device.Attributes, driver, attribute)
			if !ok {
				continue
			}

			r.values[draDevice{
				driver: driver,
				pool:   slice.Spec.Pool.Name,
				name:   device.Name,
			}] = value
		}
	}

	return nil
}
