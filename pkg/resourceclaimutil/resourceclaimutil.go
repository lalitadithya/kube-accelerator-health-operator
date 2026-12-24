package resourceclaimutil

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// FilterPodsUsingDevices keeps the pods that use one of the failed devices of kinds, or every pod for no device.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.filterPodsUsingEntity
func FilterPodsUsingDevices(
	ctx context.Context,
	reader client.Reader,
	kinds incidentv1alpha1.DeviceKinds,
	pods []*corev1.Pod,
	failed []incidentv1alpha1.EntitySelector,
) ([]*corev1.Pod, error) {
	if len(failed) == 0 {
		return pods, nil
	}

	logger := klog.FromContext(ctx)

	failedKinds := incidentv1alpha1.DeviceKinds{}

	for _, device := range failed {
		kind, supportedEntity := kinds[device.Kind]
		if !supportedEntity {
			return nil, fmt.Errorf("unsupported impacted entity for partial drains: %s", device.Kind)
		}

		failedKinds[device.Kind] = kind
	}

	logger.V(4).Info("Filtering pods using devices for a partial node drain", "devices", failed)

	var filteredPods []*corev1.Pod

	for _, pod := range pods {
		deviceAnnotation, hasAnnotation, err := podDeviceAnnotation(pod)
		if err != nil {
			return nil, fmt.Errorf("failed to read the device annotation of pod %s: %w", pod.Name, err)
		}

		for _, name := range failedKinds.Names() {
			err = checkAnnotationRecordsRequests(ctx, reader, pod, failedKinds[name], deviceAnnotation, hasAnnotation)
			if err != nil {
				return nil, fmt.Errorf("failed to scope the partial drain to the %s devices: %w", name, err)
			}
		}

		for _, device := range failed {
			annotationKeys := failedKinds[device.Kind].AnnotationKeys()
			if isPodUsingPartialDrainEntity(deviceAnnotation, annotationKeys, device) {
				logger.V(2).Info("Pod is eligible to be drained since it's using impacted entity",
					"podName", pod.Name,
					"nodeName", pod.Spec.NodeName,
					"entityType", device.Kind,
					"entityValue", device.Match)
				filteredPods = append(filteredPods, pod)

				break
			}
		}
	}

	return filteredPods, nil
}

// UsesDevice reports whether the pod uses a device of kinds: the device annotation, a limit, or a DeviceClass claim.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.filterPodsUsingDevices
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isPodRequestingDevices
func UsesDevice(
	ctx context.Context,
	reader client.Reader,
	kinds incidentv1alpha1.DeviceKinds,
	pod *corev1.Pod,
) (bool, error) {
	if _, annotated := pod.Annotations[devices.PodDeviceAnnotationName]; annotated {
		return true, nil
	}

	allDevices := kinds.AllDevices()
	resourceNames := allDevices.ResourceNames()

	containerRequestsDevice := areContainersRequestingDevice(pod.Spec.Containers, resourceNames)
	initContainerRequestsDevice := areContainersRequestingDevice(pod.Spec.InitContainers, resourceNames)

	if containerRequestsDevice || initContainerRequestsDevice {
		return true, nil
	}

	claiming, err := isPodClaimingDeviceClass(ctx, reader, pod, allDevices.DeviceClasses())
	if err != nil {
		return false, fmt.Errorf("failed to check the claims of pod %s: %w", pod.Name, err)
	}

	return claiming, nil
}

// isPodClaimingDeviceClass reports whether a ResourceClaim of the pod requests one of the DeviceClasses.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isPodClaimingDeviceClass
func isPodClaimingDeviceClass(
	ctx context.Context,
	reader client.Reader,
	pod *corev1.Pod,
	deviceClassNames []string,
) (bool, error) {
	if len(deviceClassNames) == 0 {
		return false, nil
	}

	for _, podClaim := range pod.Spec.ResourceClaims {
		claim, err := getPodResourceClaim(ctx, reader, pod, podClaim)
		if err != nil {
			return false, fmt.Errorf("failed to resolve claim %s: %w", podClaim.Name, err)
		}

		if claim != nil && isClaimRequestingDeviceClass(&claim.Spec, deviceClassNames) {
			return true, nil
		}
	}

	return false, nil
}

// isClaimRequestingDeviceClass reports whether a request or a sub-request of the claim has one of the DeviceClasses.
// NVSentinel: node-drainer/pkg/informers/informers.go: isClaimRequestingDeviceClass
func isClaimRequestingDeviceClass(claimSpec *resourcev1.ResourceClaimSpec, deviceClassNames []string) bool {
	for _, deviceClass := range claimDeviceClasses(claimSpec) {
		if slices.Contains(deviceClassNames, deviceClass) {
			return true
		}
	}

	return false
}

// areContainersRequestingDevice reports whether a container has a limit above zero of one of the resource names.
// NVSentinel: node-drainer/pkg/informers/informers.go: areContainersRequestingDevice
func areContainersRequestingDevice(containers []corev1.Container, resourceNames []string) bool {
	for _, resourceName := range resourceNames {
		for _, container := range containers {
			limit, ok := container.Resources.Limits[corev1.ResourceName(resourceName)]
			if ok && limit.Sign() > 0 {
				return true
			}
		}
	}

	return false
}

// podDeviceAnnotation parses the device annotation of the pod. The bool is false when the pod has none.
// NVSentinel: node-drainer/pkg/informers/informers.go: podDeviceAnnotation
func podDeviceAnnotation(pod *corev1.Pod) (devices.DeviceAnnotation, bool, error) {
	var deviceAnnotation devices.DeviceAnnotation

	deviceAnnotationJSON, ok := pod.Annotations[devices.PodDeviceAnnotationName]
	if !ok {
		return deviceAnnotation, false, nil
	}

	if err := json.Unmarshal([]byte(deviceAnnotationJSON), &deviceAnnotation); err != nil {
		return deviceAnnotation, true, fmt.Errorf("failed to parse the device annotation: %w", err)
	}

	return deviceAnnotation, true, nil
}

// checkAnnotationRecordsRequests returns an error when the pod requests a device of the kind with no annotation entry.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.checkAnnotationRecordsRequests
func checkAnnotationRecordsRequests(
	ctx context.Context,
	reader client.Reader,
	pod *corev1.Pod,
	kind incidentv1alpha1.DeviceKind,
	deviceAnnotation devices.DeviceAnnotation,
	hasAnnotation bool,
) error {
	unrecorded, err := unrecordedRequest(ctx, reader, pod, kind, deviceAnnotation)
	if err != nil {
		return fmt.Errorf("failed to check device requests for pod %s: %w", pod.Name, err)
	}

	switch {
	case unrecorded == "":
		return nil
	case !hasAnnotation:
		return fmt.Errorf("pod %s is requesting devices but is missing device annotation", pod.Name)
	default:
		return fmt.Errorf("pod %s is requesting %s but its device annotation has no entry for it", pod.Name, unrecorded)
	}
}

// unrecordedRequest describes the first device of the kind that the pod requests with no annotation entry.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.unrecordedRequest
func unrecordedRequest(
	ctx context.Context,
	reader client.Reader,
	pod *corev1.Pod,
	kind incidentv1alpha1.DeviceKind,
	deviceAnnotation devices.DeviceAnnotation,
) (string, error) {
	if unrecorded := unrecordedResourceName(pod, kind, deviceAnnotation); unrecorded != "" {
		return unrecorded, nil
	}

	unrecorded, err := unrecordedExtendedResource(ctx, reader, pod, kind, deviceAnnotation)
	if err != nil {
		return "", fmt.Errorf("failed to read the extended resources: %w", err)
	}

	if unrecorded != "" {
		return unrecorded, nil
	}

	claimsRecorded := len(pod.Spec.ResourceClaims) == 0 || hasAnnotationEntries(deviceAnnotation, kind.Drivers())
	if claimsRecorded {
		return "", nil
	}

	claimed, err := claimedDrivers(ctx, reader, pod, kind)
	if err != nil {
		return "", fmt.Errorf("failed to read the DRA drivers: %w", err)
	}

	for _, device := range claimed {
		if !hasAnnotationEntry(deviceAnnotation, device.driver) {
			return device.description, nil
		}
	}

	return "", nil
}

// unrecordedResourceName describes the first device-plugin resource of the kind with no annotation entry.
// NVSentinel: node-drainer/pkg/informers/informers.go: unrecordedResourceName
func unrecordedResourceName(
	pod *corev1.Pod,
	kind incidentv1alpha1.DeviceKind,
	deviceAnnotation devices.DeviceAnnotation,
) string {
	for _, resourceName := range kind.ResourceNames() {
		isRequested := requestedByDevicePlugin(pod, resourceName)
		isRecorded := hasAnnotationEntry(deviceAnnotation, resourceName)

		if isRequested && !isRecorded {
			return "resource " + resourceName
		}
	}

	return ""
}

// unrecordedExtendedResource describes the first DRA extended resource of the kind with no annotation entry.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.unrecordedExtendedResource
func unrecordedExtendedResource(
	ctx context.Context,
	reader client.Reader,
	pod *corev1.Pod,
	kind incidentv1alpha1.DeviceKind,
	deviceAnnotation devices.DeviceAnnotation,
) (string, error) {
	status := pod.Status.ExtendedResourceClaimStatus
	if status == nil || len(status.RequestMappings) == 0 {
		return "", nil
	}

	resourceByRequest := map[string]string{}
	for _, mapping := range status.RequestMappings {
		resourceByRequest[mapping.RequestName] = mapping.ResourceName
	}

	claim := &resourcev1.ResourceClaim{}
	claimKey := client.ObjectKey{Namespace: pod.Namespace, Name: status.ResourceClaimName}

	if err := reader.Get(ctx, claimKey, claim); err != nil {
		return "", fmt.Errorf(
			"failed to get ResourceClaim %s/%s from the cache: %w",
			pod.Namespace,
			status.ResourceClaimName,
			err,
		)
	}

	if claim.Status.Allocation == nil {
		return "", fmt.Errorf("ResourceClaim %s/%s is not allocated yet", pod.Namespace, status.ResourceClaimName)
	}

	return unrecordedAllocation(claim.Status.Allocation.Devices.Results, resourceByRequest, kind, deviceAnnotation)
}

// unrecordedAllocation describes the first device of the kind in a generated claim with no annotation entry.
// NVSentinel: node-drainer/pkg/informers/informers.go: unrecordedAllocation
func unrecordedAllocation(
	results []resourcev1.DeviceRequestAllocationResult,
	resourceByRequest map[string]string,
	kind incidentv1alpha1.DeviceKind,
	deviceAnnotation devices.DeviceAnnotation,
) (string, error) {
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
			return "", fmt.Errorf(
				"resource %s is served by DRA driver %s, which the device kind does not list",
				resourceName,
				result.Driver,
			)
		}

		if !hasAnnotationEntry(deviceAnnotation, result.Driver) {
			return fmt.Sprintf("resource %s through DRA driver %s", resourceName, result.Driver), nil
		}
	}

	return "", nil
}

// hasAnnotationEntry reports whether the device annotation has an entry for name.
// NVSentinel: node-drainer/pkg/informers/informers.go: hasAnnotationEntry
func hasAnnotationEntry(deviceAnnotation devices.DeviceAnnotation, name string) bool {
	_, ok := deviceAnnotation.Devices[name]
	return ok
}

// hasAnnotationEntries reports whether the device annotation has an entry for each of names.
// NVSentinel: node-drainer/pkg/informers/informers.go: hasAnnotationEntries
func hasAnnotationEntries(deviceAnnotation devices.DeviceAnnotation, names []string) bool {
	for _, name := range names {
		if !hasAnnotationEntry(deviceAnnotation, name) {
			return false
		}
	}

	return true
}

// requestedByDevicePlugin reports whether a container has a limit above zero of the resource that no DRA driver serves.
// NVSentinel: node-drainer/pkg/informers/informers.go: resourceRequestSources
// NVSentinel: node-drainer/pkg/informers/informers.go: areContainersRequestingDevice
func requestedByDevicePlugin(pod *corev1.Pod, resourceName string) bool {
	for _, containers := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for _, container := range containers {
			limit, ok := container.Resources.Limits[corev1.ResourceName(resourceName)]
			hasLimit := ok && limit.Sign() > 0

			if hasLimit && !isResourceServedByDRA(pod, container.Name, resourceName) {
				return true
			}
		}
	}

	return false
}

// isResourceServedByDRA reports whether the extended resource claim status maps the resource of the container to DRA.
// NVSentinel: node-drainer/pkg/informers/informers.go: isResourceServedByDRA
func isResourceServedByDRA(pod *corev1.Pod, containerName, resourceName string) bool {
	status := pod.Status.ExtendedResourceClaimStatus
	if status == nil {
		return false
	}

	for _, mapping := range status.RequestMappings {
		if mapping.ContainerName == containerName && mapping.ResourceName == resourceName {
			return true
		}
	}

	return false
}

// claimedDriver is a DRA driver of the kind that a claim of the pod uses, with a description for errors.
// NVSentinel: node-drainer/pkg/informers/informers.go: claimedDriver
type claimedDriver struct {
	// driver is the name of the DRA driver.
	driver string
	// description describes the claim of the driver for the errors.
	description string
}

// claimedDrivers returns the DRA drivers of the kind that the claims of the pod use.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.claimedDrivers
func claimedDrivers(
	ctx context.Context,
	reader client.Reader,
	pod *corev1.Pod,
	kind incidentv1alpha1.DeviceKind,
) ([]claimedDriver, error) {
	var claimed []claimedDriver

	for _, podClaim := range pod.Spec.ResourceClaims {
		claim, err := getPodResourceClaim(ctx, reader, pod, podClaim)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve claim %s: %w", podClaim.Name, err)
		}

		if claim != nil {
			claimed = append(claimed, claimDrivers(claim, kind)...)
		}
	}

	return claimed, nil
}

// claimDrivers returns the DRA drivers of the kind of the claim: from its allocation, or else from its DeviceClasses.
// NVSentinel: node-drainer/pkg/informers/informers.go: claimDrivers
func claimDrivers(claim *resourcev1.ResourceClaim, kind incidentv1alpha1.DeviceKind) []claimedDriver {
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

// getPodResourceClaim returns the ResourceClaim of a pod claim, or nil when the pod needs no claim for it.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.getPodResourceClaim
func getPodResourceClaim(
	ctx context.Context,
	reader client.Reader,
	pod *corev1.Pod,
	podClaim corev1.PodResourceClaim,
) (*resourcev1.ResourceClaim, error) {
	claimName := podClaim.ResourceClaimName
	if claimName == nil {
		for _, claimStatus := range pod.Status.ResourceClaimStatuses {
			if claimStatus.Name == podClaim.Name {
				if claimStatus.ResourceClaimName == nil {
					return nil, nil
				}

				claimName = claimStatus.ResourceClaimName

				break
			}
		}
	}

	if claimName == nil {
		return nil, errors.New("no ResourceClaim is bound to the claim")
	}

	claim := &resourcev1.ResourceClaim{}
	claimKey := client.ObjectKey{Namespace: pod.Namespace, Name: *claimName}

	if err := reader.Get(ctx, claimKey, claim); err != nil {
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

// isPodUsingPartialDrainEntity reports whether the device annotation lists the device under one of annotationKeys.
// NVSentinel: node-drainer/pkg/informers/informers.go: isPodUsingPartialDrainEntity
func isPodUsingPartialDrainEntity(
	deviceAnnotation devices.DeviceAnnotation,
	annotationKeys []string,
	partialDrainEntity incidentv1alpha1.EntitySelector,
) bool {
	for _, key := range annotationKeys {
		if devicesForKey, ok := deviceAnnotation.Devices[key]; ok {
			if slices.Contains(devicesForKey, partialDrainEntity.Match) {
				return true
			}
		}
	}

	return false
}
