package informers

// This file selects the pods of a partial drain. The devices of the Incident replace the partial drain entity of a
// health event.

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// SupportsDevice reports whether a partial drain can find the pods of a device of the kind. That is the case when
// the pod device mapper records the devices of the kind.
func (i *Informers) SupportsDevice(kind string) bool {
	_, ok := i.kinds[kind]

	return ok
}

// filterPodsUsingDevices keeps the pods that use one of the failed devices. No device is a full drain: it keeps
// every pod. The pod device mapper lists the devices of a pod in an annotation, by device-plugin resource name or DRA
// driver name:
//
//	annotations:
//	  dgxc.nvidia.com/devices: '{"devices":{"gpu.example.com":["gpu-123"]}}'
//
// For the failed GPU gpu-123, it keeps the pods with gpu-123 under a name of the kind GPU. It fails when the
// annotation misses a device of the kind that a pod requests: the pod can use the failed device.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.filterPodsUsingEntity
func (i *Informers) filterPodsUsingDevices(ctx context.Context, pods []*v1.Pod, failed []v1alpha1.EntitySelector,
	nodeName string) ([]*v1.Pod, error) {
	if len(failed) == 0 {
		return pods, nil
	}

	logger := klog.FromContext(ctx)

	kinds := devices.Kinds{}

	for _, device := range failed {
		kind, supportedEntity := i.kinds[device.Kind]
		if !supportedEntity {
			return nil, fmt.Errorf("unsupported impacted entity for partial drains: %s", device.Kind)
		}

		kinds[device.Kind] = kind
	}

	logger.V(4).Info("Filtering pods using devices for a partial node drain", "nodeName", nodeName,
		"devices", failed)

	var filteredPods []*v1.Pod

	for _, pod := range pods {
		deviceAnnotation, hasAnnotation, err := podDeviceAnnotation(pod)
		if err != nil {
			return nil, fmt.Errorf("failed to read the device annotation of pod %s: %w", pod.Name, err)
		}

		for _, name := range kinds.Names() {
			if err := i.checkAnnotationRecordsRequests(ctx, pod, kinds[name], deviceAnnotation, hasAnnotation); err != nil {
				return nil, fmt.Errorf("failed to scope the partial drain to the %s devices: %w", name, err)
			}
		}

		for _, device := range failed {
			if isPodUsingPartialDrainEntity(deviceAnnotation, kinds[device.Kind].AnnotationKeys(), device) {
				logger.V(2).Info("Pod is eligible to be drained since it's using impacted entity",
					"podName", pod.Name, "nodeName", nodeName, "entityType", device.Kind,
					"entityValue", device.Match)
				filteredPods = append(filteredPods, pod)

				break
			}
		}
	}

	return filteredPods, nil
}

// podDeviceAnnotation parses the device annotation of the pod. The bool is false when the pod has none.
// NVSentinel: node-drainer/pkg/informers/informers.go: podDeviceAnnotation
func podDeviceAnnotation(pod *v1.Pod) (devices.DeviceAnnotation, bool, error) {
	var deviceAnnotation devices.DeviceAnnotation

	deviceAnnotationJSON, ok := pod.Annotations[devices.PodDeviceAnnotationName]
	if !ok {
		return deviceAnnotation, false, nil
	}

	if err := json.Unmarshal([]byte(deviceAnnotationJSON), &deviceAnnotation); err != nil {
		return deviceAnnotation, true, fmt.Errorf("error unmarshalling device annotation for pod %s: %w", pod.Name, err)
	}

	return deviceAnnotation, true, nil
}

// checkAnnotationRecordsRequests returns an error when the pod requests a device of the kind, and the device
// annotation has no entry for it.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.checkAnnotationRecordsRequests
func (i *Informers) checkAnnotationRecordsRequests(ctx context.Context, pod *v1.Pod, kind devices.Kind,
	deviceAnnotation devices.DeviceAnnotation, hasAnnotation bool) error {
	unrecorded, err := i.unrecordedRequest(ctx, pod, kind, deviceAnnotation)
	if err != nil {
		return fmt.Errorf("failed to check device requests for pod %s: %w", pod.Name, err)
	}

	switch {
	case unrecorded == "":
		return nil
	case !hasAnnotation:
		return fmt.Errorf("pod %s is requesting devices but is missing device annotation; "+
			"partial drains need the pod device mapper (podDeviceMapper.enabled)", pod.Name)
	default:
		// The mapper did not see the pod yet, does not support the device, or wrote the annotation before the operator
		// configured the device. In each case, the pod can use the failed device, so the drain waits.
		return fmt.Errorf("pod %s is requesting %s but its device annotation has no entry for it; "+
			"the partial drain waits until the pod device mapper records the device, "+
			"and a device that the mapper does not support keeps it waiting", pod.Name, unrecorded)
	}
}

// unrecordedRequest describes the first device of the kind that the pod requests with no entry in the device
// annotation. It returns "" when the annotation records every request. It reads the resource names of the container
// limits, and the DRA drivers of the claims of the pod: the annotation uses these names.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.unrecordedRequest
func (i *Informers) unrecordedRequest(ctx context.Context, pod *v1.Pod, kind devices.Kind,
	deviceAnnotation devices.DeviceAnnotation) (string, error) {
	if unrecorded := unrecordedResourceName(pod, kind, deviceAnnotation); unrecorded != "" {
		return unrecorded, nil
	}

	unrecorded, err := i.unrecordedExtendedResource(ctx, pod, kind, deviceAnnotation)
	if err != nil || unrecorded != "" {
		return unrecorded, err
	}

	// Skip the read of the claims when the annotation has an entry for every driver of the kind.
	if len(pod.Spec.ResourceClaims) == 0 || hasAnnotationEntries(deviceAnnotation, kind.Drivers()) {
		return "", nil
	}

	claimed, err := i.claimedDrivers(ctx, pod, kind)
	if err != nil {
		return "", fmt.Errorf("failed to read the DRA drivers of pod %s: %w", pod.Name, err)
	}

	for _, device := range claimed {
		if !hasAnnotationEntry(deviceAnnotation, device.driver) {
			return device.description, nil
		}
	}

	return "", nil
}

// unrecordedResourceName describes the first resource name of the kind that a device plugin serves to the pod, with
// no entry in the device annotation. It returns "" when there is none. unrecordedExtendedResource checks a limit that
// a DRA driver serves.
// NVSentinel: node-drainer/pkg/informers/informers.go: unrecordedResourceName
func unrecordedResourceName(pod *v1.Pod, kind devices.Kind, deviceAnnotation devices.DeviceAnnotation) string {
	for _, resourceName := range kind.ResourceNames() {
		byDevicePlugin, _ := resourceRequestSources(pod, resourceName)
		if byDevicePlugin && !hasAnnotationEntry(deviceAnnotation, resourceName) {
			return "resource " + resourceName
		}
	}

	return ""
}

// unrecordedExtendedResource describes the first resource name of the kind that a DRA driver serves to the pod, with
// no entry in the device annotation. It returns "" when there is none. The scheduler serves such a limit through a
// claim that it generates (status.extendedResourceClaimStatus). The kubelet reports these devices as DRA devices. So
// the mapper records them under the driver of the claim allocation, not under the resource name.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.unrecordedExtendedResource
func (i *Informers) unrecordedExtendedResource(ctx context.Context, pod *v1.Pod, kind devices.Kind,
	deviceAnnotation devices.DeviceAnnotation) (string, error) {
	status := pod.Status.ExtendedResourceClaimStatus
	if status == nil || len(status.RequestMappings) == 0 {
		return "", nil
	}

	resourceByRequest := map[string]string{}
	for _, mapping := range status.RequestMappings {
		resourceByRequest[mapping.RequestName] = mapping.ResourceName
	}

	claim := &resourcev1.ResourceClaim{}
	if err := i.cache.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: status.ResourceClaimName},
		claim); err != nil {
		return "", fmt.Errorf("failed to get ResourceClaim %s/%s from the cache: %w", pod.Namespace,
			status.ResourceClaimName, err)
	}

	// The scheduler allocates a claim before it binds the pod to a node. So a claim with no allocation means that the
	// cache lags. The drain fails and tries again.
	if claim.Status.Allocation == nil {
		return "", fmt.Errorf("ResourceClaim %s/%s is not allocated yet", pod.Namespace, status.ResourceClaimName)
	}

	return unrecordedAllocation(claim.Status.Allocation.Devices.Results, resourceByRequest, kind, deviceAnnotation)
}

// unrecordedAllocation describes the first device of the kind in the results of a generated claim, with no entry in
// the device annotation. It returns "" when there is none. A device is of the kind when the kind lists its driver, or
// when the pod requests it under a resource name of the kind. A kind with only DRA entries has no resource names.
//
// The drain selects pods only by the names of the kind. So a device of a driver that the kind does not list fails the
// drain. Otherwise, the drain ends with no pod selected.
// NVSentinel: node-drainer/pkg/informers/informers.go: unrecordedAllocation
func unrecordedAllocation(results []resourcev1.DeviceRequestAllocationResult, resourceByRequest map[string]string,
	kind devices.Kind, deviceAnnotation devices.DeviceAnnotation) (string, error) {
	resourceNames := kind.ResourceNames()
	drivers := kind.Drivers()

	for _, result := range results {
		resourceName, ok := resourceByRequest[result.Request]
		if !ok {
			continue
		}

		driverListed := slices.Contains(drivers, result.Driver)
		if !driverListed && !slices.Contains(resourceNames, resourceName) {
			continue
		}

		if !driverListed {
			return "", fmt.Errorf("resource %s is served by DRA driver %s, which the device kind does not list; "+
				"add the driver to podDeviceMapper.partialRemediationEntityTypes", resourceName, result.Driver)
		}

		if !hasAnnotationEntry(deviceAnnotation, result.Driver) {
			return fmt.Sprintf("resource %s through DRA driver %s", resourceName, result.Driver), nil
		}
	}

	return "", nil
}

// NVSentinel: node-drainer/pkg/informers/informers.go: hasAnnotationEntry
func hasAnnotationEntry(deviceAnnotation devices.DeviceAnnotation, name string) bool {
	_, ok := deviceAnnotation.Devices[name]
	return ok
}

// NVSentinel: node-drainer/pkg/informers/informers.go: hasAnnotationEntries
func hasAnnotationEntries(deviceAnnotation devices.DeviceAnnotation, names []string) bool {
	for _, name := range names {
		if !hasAnnotationEntry(deviceAnnotation, name) {
			return false
		}
	}

	return true
}

// resourceRequestSources reports how the containers of the pod get the resource. byDevicePlugin is true when a device
// plugin serves a container. byDRA is true when a DRA driver serves a container, through a claim that the scheduler
// generates.
// NVSentinel: node-drainer/pkg/informers/informers.go: resourceRequestSources
func resourceRequestSources(pod *v1.Pod, resourceName string) (byDevicePlugin, byDRA bool) {
	resourceNames := []string{resourceName}

	for _, containers := range [][]v1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for _, container := range containers {
			if !areContainersRequestingDevice([]v1.Container{container}, resourceNames) {
				continue
			}

			if isResourceServedByDRA(pod, container.Name, resourceName) {
				byDRA = true
			} else {
				byDevicePlugin = true
			}
		}
	}

	return byDevicePlugin, byDRA
}

// isResourceServedByDRA reports whether status.extendedResourceClaimStatus maps the resource of the container to
// a DRA request. The scheduler writes it only when a DRA driver serves the resource name.
// NVSentinel: node-drainer/pkg/informers/informers.go: isResourceServedByDRA
func isResourceServedByDRA(pod *v1.Pod, containerName, resourceName string) bool {
	status := pod.Status.ExtendedResourceClaimStatus
	if status == nil {
		return false
	}

	return slices.ContainsFunc(status.RequestMappings, func(mapping v1.ContainerExtendedResourceRequest) bool {
		return mapping.ContainerName == containerName && mapping.ResourceName == resourceName
	})
}

// claimedDriver is a DRA driver of the kind that a claim of the pod uses, with a description for errors.
// NVSentinel: node-drainer/pkg/informers/informers.go: claimedDriver
type claimedDriver struct {
	driver      string
	description string
}

// claimedDrivers returns the DRA drivers of the kind that the claims of the pod use.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.claimedDrivers
func (i *Informers) claimedDrivers(ctx context.Context, pod *v1.Pod, kind devices.Kind) ([]claimedDriver, error) {
	var claimed []claimedDriver

	for _, podClaim := range pod.Spec.ResourceClaims {
		claim, err := i.getPodResourceClaim(ctx, pod, podClaim)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve claim %s of pod %s/%s: %w",
				podClaim.Name, pod.Namespace, pod.Name, err)
		}

		if claim != nil {
			claimed = append(claimed, claimDrivers(claim, kind)...)
		}
	}

	return claimed, nil
}

// claimDrivers returns the DRA drivers of the kind that the claim uses. For an allocated claim, they come from the
// allocation, so a FirstAvailable sub-request that the scheduler did not choose does not count. For a claim with no
// allocation, they come from the DeviceClasses of every request and sub-request.
// NVSentinel: node-drainer/pkg/informers/informers.go: claimDrivers
func claimDrivers(claim *resourcev1.ResourceClaim, kind devices.Kind) []claimedDriver {
	var claimed []claimedDriver

	if allocation := claim.Status.Allocation; allocation != nil {
		drivers := kind.Drivers()

		for _, result := range allocation.Devices.Results {
			if slices.Contains(drivers, result.Driver) {
				claimed = append(claimed, claimedDriver{
					driver:      result.Driver,
					description: "a device of DRA driver " + result.Driver,
				})
			}
		}

		return claimed
	}

	for _, deviceClass := range claimDeviceClasses(&claim.Spec) {
		if driver, ok := kind.DriverForDeviceClass(deviceClass); ok {
			claimed = append(claimed, claimedDriver{
				driver:      driver,
				description: fmt.Sprintf("DeviceClass %s of DRA driver %s", deviceClass, driver),
			})
		}
	}

	return claimed
}

// getPodResourceClaim returns the ResourceClaim that a pod claim uses, or nil when the pod needs no claim for it.
// Before the scheduler binds the pod, status.resourceClaimStatuses names the claim that the control plane generates
// from a ResourceClaimTemplate. So the lookup never reads the template, and a deleted template has no effect.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.getPodResourceClaim
func (i *Informers) getPodResourceClaim(ctx context.Context, pod *v1.Pod,
	podClaim v1.PodResourceClaim) (*resourcev1.ResourceClaim, error) {
	claimName := podClaim.ResourceClaimName
	if claimName == nil {
		for _, claimStatus := range pod.Status.ResourceClaimStatuses {
			if claimStatus.Name == podClaim.Name {
				// An empty name means that the pod needs no generated claim, so the entry holds no device.
				if claimStatus.ResourceClaimName == nil {
					return nil, nil
				}

				claimName = claimStatus.ResourceClaimName

				break
			}
		}
	}

	if claimName == nil {
		return nil, fmt.Errorf("no ResourceClaim is bound to claim %s of pod %s/%s", podClaim.Name, pod.Namespace, pod.Name)
	}

	// The control plane creates and allocates a claim before its pod starts, so the cache has it. A claim that the
	// cache does not have fails the drain, and the drain tries again.
	claim := &resourcev1.ResourceClaim{}
	if err := i.cache.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: *claimName}, claim); err != nil {
		return nil, fmt.Errorf("failed to get ResourceClaim %s/%s from the cache: %w", pod.Namespace, *claimName, err)
	}

	return claim, nil
}

// claimDeviceClasses returns the DeviceClasses of every request and sub-request of the claim.
// NVSentinel: node-drainer/pkg/informers/informers.go: claimDeviceClasses
func claimDeviceClasses(claimSpec *resourcev1.ResourceClaimSpec) []string {
	var deviceClasses []string

	for _, request := range claimSpec.Devices.Requests {
		if request.Exactly != nil {
			deviceClasses = append(deviceClasses, request.Exactly.DeviceClassName)
		}

		for _, subRequest := range request.FirstAvailable {
			deviceClasses = append(deviceClasses, subRequest.DeviceClassName)
		}
	}

	return deviceClasses
}

// NVSentinel: node-drainer/pkg/informers/informers.go: isPodUsingPartialDrainEntity
func isPodUsingPartialDrainEntity(deviceAnnotation devices.DeviceAnnotation, annotationKeys []string,
	partialDrainEntity v1alpha1.EntitySelector) bool {
	for _, key := range annotationKeys {
		if devicesForKey, ok := deviceAnnotation.Devices[key]; ok {
			if slices.Contains(devicesForKey, partialDrainEntity.Match) {
				return true
			}
		}
	}

	return false
}

// NVSentinel: node-drainer/pkg/informers/informers.go: areContainersRequestingDevice
func areContainersRequestingDevice(containers []v1.Container, resourceNames []string) bool {
	for _, resourceName := range resourceNames {
		for _, container := range containers {
			if qty, ok := container.Resources.Limits[v1.ResourceName(resourceName)]; ok {
				if qty.Cmp(resource.MustParse("0")) == 1 {
					return true
				}
			}
		}
	}

	return false
}
