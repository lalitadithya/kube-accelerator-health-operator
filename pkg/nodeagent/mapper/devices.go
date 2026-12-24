package mapper

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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

// newDeviceFilter collects the devices of every kind: Validate allows one attribute for each driver.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: newDeviceFilter
func newDeviceFilter(kinds incidentv1alpha1.DeviceKinds) deviceFilter {
	filter := deviceFilter{
		resourceNames:       map[string]bool{},
		attributeByDriver:   map[string]string{},
		separatorByResource: map[string]string{},
	}

	for _, device := range kinds.AllDevices().Devices {
		for _, name := range device.ResourceNames {
			filter.resourceNames[name] = true

			if device.ReplicaSeparator != "" {
				filter.separatorByResource[name] = device.ReplicaSeparator
			}
		}

		if device.Driver != "" {
			filter.attributeByDriver[device.Driver] = device.EntityValueAttribute
		}
	}

	return filter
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

// draDevice identifies a device that the kubelet reports for a DRA allocation.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: draDevice
type draDevice struct {
	// driver is the name of the DRA driver.
	driver string
	// pool is the name of the pool of the device.
	pool string
	// name is the name of the device in the pool.
	name string
}

// ErrDRALookupFailed is the error of a failed list of ResourceSlices: the result still holds the other devices.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: ErrDRALookupFailed
var ErrDRALookupFailed = errors.New("failed to look up the DRA devices in the ResourceSlices")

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

// newResourceSliceResolver returns a resolver of the devices of the drivers of attributeByDriver on the node.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: newResourceSliceResolver
func newResourceSliceResolver(
	clientset kubernetes.Interface,
	nodeName string,
	attributeByDriver map[string]string,
) *resourceSliceResolver {
	return &resourceSliceResolver{
		clientset:         clientset,
		nodeName:          nodeName,
		attributeByDriver: attributeByDriver,
		values:            map[draDevice]string{},
	}
}

// resolve returns the value of each device that it finds, and an error that wraps ErrDRALookupFailed for a failed list.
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

	resolved := make(map[draDevice]string, len(draDevices))

	for _, device := range draDevices {
		if value, ok := r.values[device]; ok {
			resolved[device] = value
		}
	}

	return resolved, errors.Join(errs...)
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
		return fmt.Errorf(
			"%w: failed to list the ResourceSlices of driver %s on node %s: %w",
			ErrDRALookupFailed,
			driver,
			r.nodeName,
			err,
		)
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

// currentPoolSlices returns the slices of the newest generation of each pool: the older generations are stale.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: currentPoolSlices
func currentPoolSlices(resourceSlices []resourcev1.ResourceSlice) []resourcev1.ResourceSlice {
	newestGeneration := map[string]int64{}

	for _, slice := range resourceSlices {
		newest, seen := newestGeneration[slice.Spec.Pool.Name]
		if !seen || slice.Spec.Pool.Generation > newest {
			newestGeneration[slice.Spec.Pool.Name] = slice.Spec.Pool.Generation
		}
	}

	var current []resourcev1.ResourceSlice

	for _, slice := range resourceSlices {
		if slice.Spec.Pool.Generation == newestGeneration[slice.Spec.Pool.Name] {
			current = append(current, slice)
		}
	}

	return current
}

// attributeValue returns the string value of the attribute name, with or without the domain of the driver.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: attributeValue
func attributeValue(
	attributes map[resourcev1.QualifiedName]resourcev1.DeviceAttribute,
	driver string,
	name string,
) (string, bool) {
	names := []string{name}

	if unqualified, found := strings.CutPrefix(name, driver+"/"); found {
		names = append(names, unqualified)
	} else if !strings.Contains(name, "/") {
		names = append(names, driver+"/"+name)
	}

	for _, candidate := range names {
		attribute, ok := attributes[resourcev1.QualifiedName(candidate)]
		hasValue := ok && attribute.StringValue != nil && *attribute.StringValue != ""

		if hasValue {
			return *attribute.StringValue, true
		}
	}

	return "", false
}
