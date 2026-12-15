package informers

// This file is the pod selection of a partial drain of the node-drainer of NVSentinel (filterPodsUsingEntity and its
// checks in informers.go), for the devices of an Incident in place of the partial drain entity of a health event: a
// drain at the scope of a device moves only the pods that use one of the failed devices.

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

// SupportsDevice reports whether a partial drain can select the pods of a device of the kind: the pod device mapper
// records the devices of the kind.
func (i *Informers) SupportsDevice(kind string) bool {
	_, ok := i.kinds[kind]

	return ok
}

/*
filterPodsUsingDevices keeps the pods that use one of the failed devices. No device is a full drain, so every pod is
kept. The decision of the drain picks the devices: the devices of the open failures of the Incident, when the recovery
of each failure is at the scope of a device.

The pod device mapper records the devices of each pod in a pod annotation, keyed by the device-plugin resource name or
the DRA driver name:

	annotations:
	  dgxc.nvidia.com/devices: '{"devices":{"gpu.example.com":["gpu-123"]}}'

For a failed device of the kind GPU with the ID gpu-123, we only drain the pods whose annotation lists gpu-123 under a
resource name or a driver of the kind GPU.

The annotation can miss a device: the mapper has not seen the pod yet, or it wrote the annotation before the operator
configured that resource name or driver. Such a pod could use the failed device, so the drain fails and is retried
until the mapper records the device.
*/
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
		// The mapper may not have seen the pod yet, or it may not support the device at all. Either way the pod
		// could use the failed device, so the drain waits.
		return fmt.Errorf("pod %s is requesting %s but its device annotation has no entry for it; "+
			"the partial drain waits until the pod device mapper records the device, "+
			"and a device that the mapper does not support keeps it waiting", pod.Name, unrecorded)
	}
}

// unrecordedRequest describes the first device of the kind that the pod requests and the device annotation has no
// entry for, or returns "" when the annotation records every request. Resource names come from container limits. DRA
// requests come from the drivers of the pod's claims (see claimDrivers), which are the names the annotation uses.
func (i *Informers) unrecordedRequest(ctx context.Context, pod *v1.Pod, kind devices.Kind,
	deviceAnnotation devices.DeviceAnnotation) (string, error) {
	if unrecorded := unrecordedResourceName(pod, kind, deviceAnnotation); unrecorded != "" {
		return unrecorded, nil
	}

	unrecorded, err := i.unrecordedExtendedResource(ctx, pod, kind, deviceAnnotation)
	if err != nil || unrecorded != "" {
		return unrecorded, err
	}

	// Reading a claim reads the cache, so skip it when the annotation has an entry for every driver.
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

// unrecordedResourceName describes the first resource name of the kind that a device plugin serves to the pod and the
// device annotation has no entry for, or returns "". A limit that a DRA driver serves is checked by
// unrecordedExtendedResource.
func unrecordedResourceName(pod *v1.Pod, kind devices.Kind, deviceAnnotation devices.DeviceAnnotation) string {
	for _, resourceName := range kind.ResourceNames() {
		byDevicePlugin, _ := resourceRequestSources(pod, resourceName)
		if byDevicePlugin && !hasAnnotationEntry(deviceAnnotation, resourceName) {
			return "resource " + resourceName
		}
	}

	return ""
}

// unrecordedExtendedResource describes the first resource name of the kind that a DRA driver serves to the pod and the
// device annotation has no entry for, or returns "". The scheduler serves such a limit through a claim that it
// generates (status.extendedResourceClaimStatus). The kubelet reports those devices as DRA devices, so the mapper
// records them under the name of the driver that the claim allocated, not under the resource name.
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

	// A claim is allocated before its pod is bound to a node, so the cache has not caught up with this claim yet.
	// The drain fails and is retried.
	if claim.Status.Allocation == nil {
		return "", fmt.Errorf("ResourceClaim %s/%s is not allocated yet", pod.Namespace, status.ResourceClaimName)
	}

	return unrecordedAllocation(claim.Status.Allocation.Devices.Results, resourceByRequest, kind, deviceAnnotation)
}

// unrecordedAllocation describes the first device of the kind in the results of a generated claim that the device
// annotation has no entry for, or returns "". A device belongs to the kind when its driver is a driver of the kind,
// or when the pod requested it under a resource name of the kind. A kind with only DRA entries has no resource
// names.
//
// The drain selects pods only by the names of the kind, so it cannot select a pod for a device of a driver that the
// kind does not list. Such a device fails the drain instead of passing it with no pod selected.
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

func hasAnnotationEntry(deviceAnnotation devices.DeviceAnnotation, name string) bool {
	_, ok := deviceAnnotation.Devices[name]
	return ok
}

func hasAnnotationEntries(deviceAnnotation devices.DeviceAnnotation, names []string) bool {
	for _, name := range names {
		if !hasAnnotationEntry(deviceAnnotation, name) {
			return false
		}
	}

	return true
}

// resourceRequestSources reports whether a container of the pod gets the resource from a device plugin, and
// whether a container gets it from a DRA driver through the claim that the scheduler generates for it.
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
type claimedDriver struct {
	driver      string
	description string
}

// claimedDrivers returns the DRA drivers of the kind that the claims of the pod use.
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
// allocation, so a FirstAvailable sub-request that was not selected does not count. For a claim that is not allocated
// yet, they come from the DeviceClasses of every request and sub-request.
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

// getPodResourceClaim returns the ResourceClaim a pod claim uses, or nil when the pod needs no claim for it. A claim
// generated from a ResourceClaimTemplate is bound to the pod in status.resourceClaimStatuses before the pod is
// scheduled, so the template itself is never read and deleting it does not affect the lookup.
func (i *Informers) getPodResourceClaim(ctx context.Context, pod *v1.Pod,
	podClaim v1.PodResourceClaim) (*resourcev1.ResourceClaim, error) {
	claimName := podClaim.ResourceClaimName
	if claimName == nil {
		for _, claimStatus := range pod.Status.ResourceClaimStatuses {
			if claimStatus.Name == podClaim.Name {
				// An unset name means generating a claim was not necessary, so the entry holds no device.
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

	// A claim is created and allocated before its pod starts, so the cache has it. A claim that is not in the cache
	// fails the drain, which is retried.
	claim := &resourcev1.ResourceClaim{}
	if err := i.cache.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: *claimName}, claim); err != nil {
		return nil, fmt.Errorf("failed to get ResourceClaim %s/%s from the cache: %w", pod.Namespace, *claimName, err)
	}

	return claim, nil
}

// claimDeviceClasses returns the DeviceClasses of every request and sub-request of the claim.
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
