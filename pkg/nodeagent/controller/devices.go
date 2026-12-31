package controller

import (
	"strings"

	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/client-go/kubernetes"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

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
