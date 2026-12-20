package cache

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// GangConfigVolumeName is the name of the volume with the ConfigMap of the peers that the webhook adds to a gang pod.
// NVSentinel: preflight/pkg/gang/types/types.go: GangConfigVolumeName
const GangConfigVolumeName = "accelerator-health-gang-config"

// IsDaemonSetOwned reports whether a DaemonSet owns the pod of ownerReferences.
// NVSentinel: node-drainer/pkg/informers/informers.go: isDaemonSetOwned
func IsDaemonSetOwned(ownerReferences []metav1.OwnerReference) bool {
	for _, owner := range ownerReferences {
		if owner.Kind == "DaemonSet" {
			return true
		}
	}

	return false
}

// HasGangConfigVolume reports whether the webhook added the gang volume to the pod.
// NVSentinel: preflight/pkg/controller/gang_controller.go: hasGangConfigVolume
func HasGangConfigVolume(pod *corev1.Pod) bool {
	for _, vol := range pod.Spec.Volumes {
		if vol.Name == GangConfigVolumeName {
			return true
		}
	}

	return false
}

// drainerPodTransform keeps only the identity of a DaemonSet pod, and of another pod the fields that the drains read.
// NVSentinel: node-drainer/pkg/informers/informers.go: excludedPodTransform
func drainerPodTransform(podLabelKeys ...string) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return obj, nil
		}

		if !IsDaemonSetOwned(pod.OwnerReferences) {
			return drainEligiblePodCacheObject(pod, podLabelKeys...), nil
		}

		return &corev1.Pod{
			ObjectMeta: identityObjectMeta(
				pod.Name,
				pod.Namespace,
				pod.UID,
				pod.ResourceVersion,
				nil,
			),
		}, nil
	}
}

// drainEligiblePodCacheObject returns a copy of pod with only the fields that the node index and the drains read.
// NVSentinel: node-drainer/pkg/informers/informers.go: drainEligiblePodCacheObject
func drainEligiblePodCacheObject(pod *corev1.Pod, podLabelKeys ...string) *corev1.Pod {
	var podLabels map[string]string

	for _, key := range podLabelKeys {
		if value, exists := pod.Labels[key]; exists {
			if podLabels == nil {
				podLabels = make(map[string]string)
			}

			podLabels[key] = value
		}
	}

	ownerReferences := make([]metav1.OwnerReference, len(pod.OwnerReferences))
	for idx, owner := range pod.OwnerReferences {
		ownerReferences[idx] = metav1.OwnerReference{Kind: owner.Kind}

		if owner.Controller != nil {
			ownerReferences[idx].Controller = new(*owner.Controller)
		}
	}

	var annotations map[string]string
	if podDevices, exists := pod.Annotations[devices.PodDeviceAnnotationName]; exists {
		annotations = map[string]string{devices.PodDeviceAnnotationName: podDevices}
	}

	var deletionTimestamp *metav1.Time
	if pod.DeletionTimestamp != nil {
		deletionTimestamp = pod.DeletionTimestamp.DeepCopy()
	}

	var terminationGracePeriodSeconds *int64
	if pod.Spec.TerminationGracePeriodSeconds != nil {
		terminationGracePeriodSeconds = new(*pod.Spec.TerminationGracePeriodSeconds)
	}

	return &corev1.Pod{
		TypeMeta:          pod.TypeMeta,
		Name:              pod.Name,
		Namespace:         pod.Namespace,
		UID:               pod.UID,
		ResourceVersion:   pod.ResourceVersion,
		Labels:            podLabels,
		Annotations:       annotations,
		OwnerReferences:   ownerReferences,
		DeletionTimestamp: deletionTimestamp,
		Spec: corev1.PodSpec{
			NodeName:                      pod.Spec.NodeName,
			TerminationGracePeriodSeconds: terminationGracePeriodSeconds,
			Containers:                    trimContainers(pod.Spec.Containers),
			InitContainers:                trimContainers(pod.Spec.InitContainers),
			ResourceClaims:                pod.Spec.ResourceClaims,
		},
		Status: corev1.PodStatus{
			Phase:                       pod.Status.Phase,
			Conditions:                  trimPodReadyConditions(pod.Status.Conditions),
			ResourceClaimStatuses:       pod.Status.ResourceClaimStatuses,
			ExtendedResourceClaimStatus: pod.Status.ExtendedResourceClaimStatus,
		},
	}
}

// trimContainers keeps the name and the limits of each container: the name links it to its extended resource claim.
// NVSentinel: node-drainer/pkg/informers/informers.go: trimContainers
func trimContainers(containers []corev1.Container) []corev1.Container {
	cached := make([]corev1.Container, len(containers))
	for idx, container := range containers {
		limits := make(corev1.ResourceList, len(container.Resources.Limits))
		for resourceName, quantity := range container.Resources.Limits {
			limits[resourceName] = quantity.DeepCopy()
		}

		cached[idx].Name = container.Name
		cached[idx].Resources.Limits = limits
	}

	return cached
}

// trimPodReadyConditions keeps the type, the status and the last transition time of the condition Ready.
// NVSentinel: node-drainer/pkg/informers/informers.go: trimPodReadyConditions
func trimPodReadyConditions(conditions []corev1.PodCondition) []corev1.PodCondition {
	var cached []corev1.PodCondition

	for _, condition := range conditions {
		if condition.Type != corev1.PodReady {
			continue
		}

		cached = append(cached, corev1.PodCondition{
			Type:               condition.Type,
			Status:             condition.Status,
			LastTransitionTime: condition.LastTransitionTime,
		})
	}

	return cached
}

// gangPodTransform keeps only the fields that the gang controller reads of a gang pod, and the identity of other pods.
// NVSentinel: preflight/pkg/controller/cache.go: podTransformForCache
func gangPodTransform(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil, fmt.Errorf("expected Pod cache object, got %T", obj)
	}

	if HasGangConfigVolume(pod) {
		return transformTypedPod(pod), nil
	}

	return stubTypedPod(pod), nil
}

// transformTypedPod keeps only the fields of a gang pod that the gang controller reads.
// NVSentinel: preflight/pkg/controller/cache.go: transformTypedPod
func transformTypedPod(pod *corev1.Pod) *corev1.Pod {
	objectMeta := pod.ObjectMeta
	spec := pod.Spec
	status := pod.Status

	pod.TypeMeta = metav1.TypeMeta{}
	pod.ObjectMeta = metav1.ObjectMeta{
		Name:            objectMeta.Name,
		Namespace:       objectMeta.Namespace,
		UID:             objectMeta.UID,
		ResourceVersion: objectMeta.ResourceVersion,
	}
	pod.Spec = corev1.PodSpec{
		NodeName:        spec.NodeName,
		Volumes:         gangConfigVolumesForCache(spec.Volumes),
		SchedulingGroup: spec.SchedulingGroup,
	}
	pod.Status = corev1.PodStatus{
		PodIP: status.PodIP,
	}

	return pod
}

// gangConfigVolumesForCache keeps only the gang volume, with only its name and the name of its ConfigMap.
// NVSentinel: preflight/pkg/controller/cache.go: gangConfigVolumesForCache
func gangConfigVolumesForCache(volumes []corev1.Volume) []corev1.Volume {
	for _, volume := range volumes {
		if volume.Name != GangConfigVolumeName {
			continue
		}

		cached := corev1.Volume{Name: volume.Name}
		if volume.ConfigMap != nil {
			cached.ConfigMap = &corev1.ConfigMapVolumeSource{
				Name: volume.ConfigMap.Name,
			}
		}

		return []corev1.Volume{cached}
	}

	return nil
}

// stubTypedPod reduces a pod that is not a gang pod to the identity fields that the informer needs.
// NVSentinel: preflight/pkg/controller/cache.go: stubTypedPod
func stubTypedPod(pod *corev1.Pod) *corev1.Pod {
	pod.ObjectMeta = metav1.ObjectMeta{
		Name:            pod.Name,
		Namespace:       pod.Namespace,
		UID:             pod.UID,
		ResourceVersion: pod.ResourceVersion,
	}
	pod.TypeMeta = metav1.TypeMeta{}
	pod.Spec = corev1.PodSpec{}
	pod.Status = corev1.PodStatus{}

	return pod
}
