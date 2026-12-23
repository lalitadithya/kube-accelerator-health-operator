package cache

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// GangConfigVolumeName is the name of the volume with the ConfigMap of the peers that the webhook adds to a gang pod.
// NVSentinel: preflight/pkg/gang/types/types.go: GangConfigVolumeName
const GangConfigVolumeName = "accelerator-health-gang-config"

// gangRecords are the annotations of the records that the webhook writes on a gang pod.
var gangRecords = []string{v1alpha1.PreflightRuleAnnotation, v1alpha1.PreflightPodGroupAnnotation,
	v1alpha1.PreflightChecksAnnotation}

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

// IsIncidentOwned reports whether an Incident owns the pod of ownerReferences: a pod of the pipeline.
func IsIncidentOwned(ownerReferences []metav1.OwnerReference) bool {
	for _, owner := range ownerReferences {
		if owner.Kind == "Incident" {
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

// GangConfigMap returns the name of the ConfigMap of the gang volume of the pod, or "" when the pod has none.
// NVSentinel: preflight/pkg/controller/gang_controller.go: webhookConfigMapName
func GangConfigMap(pod *corev1.Pod) string {
	for _, vol := range pod.Spec.Volumes {
		if vol.Name == GangConfigVolumeName && vol.ConfigMap != nil {
			return vol.ConfigMap.Name
		}
	}

	return ""
}

// podTransform returns the transform that keeps of a Pod the fields that any controller reads, with podLabelKeys.
// NVSentinel: node-drainer/pkg/informers/informers.go: excludedPodTransform
// NVSentinel: preflight/pkg/controller/cache.go: podTransformForCache
func podTransform(podLabelKeys []string) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return nil, fmt.Errorf("expected a Pod, got %T", obj)
		}

		// needed by drainer and lifecycle: the identity, which is all that a pod of a DaemonSet keeps
		kept := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace, UID: pod.UID,
			ResourceVersion: pod.ResourceVersion}}

		// needed by drainer: what a drain of a pod that it can move reads, also its node for the node index
		if !IsDaemonSetOwned(pod.OwnerReferences) {
			var grace *int64
			if pod.Spec.TerminationGracePeriodSeconds != nil {
				grace = new(*pod.Spec.TerminationGracePeriodSeconds)
			}

			kept.TypeMeta = pod.TypeMeta
			kept.Labels = podLabels(pod.Labels, podLabelKeys)
			kept.Annotations = deviceAnnotation(pod.Annotations)
			kept.OwnerReferences = ownerKinds(pod.OwnerReferences)
			kept.DeletionTimestamp = pod.DeletionTimestamp.DeepCopy()
			kept.Spec = corev1.PodSpec{
				NodeName:                      pod.Spec.NodeName,
				TerminationGracePeriodSeconds: grace,
				Containers:                    trimContainers(pod.Spec.Containers),
				InitContainers:                trimContainers(pod.Spec.InitContainers),
				ResourceClaims:                pod.Spec.ResourceClaims,
			}
			kept.Status = corev1.PodStatus{
				Phase:                       pod.Status.Phase,
				Conditions:                  trimPodReadyConditions(pod.Status.Conditions),
				ResourceClaimStatuses:       pod.Status.ResourceClaimStatuses,
				ExtendedResourceClaimStatus: pod.Status.ExtendedResourceClaimStatus,
			}
		}

		// needed by logcollector: the label and the creation time of a log collector pod, with its node and phase above
		if value, found := pod.Labels[v1alpha1.LogCollectorLabel]; found {
			if kept.Labels == nil {
				kept.Labels = map[string]string{}
			}

			kept.Labels[v1alpha1.LogCollectorLabel] = value
			kept.CreationTimestamp = pod.CreationTimestamp
		}

		// needed by preflight: what its controller reads of a pod of a gang, with the kind of a DaemonSet owner
		if volumes := gangVolume(pod.Spec.Volumes); len(volumes) > 0 {
			kept.DeletionTimestamp = pod.DeletionTimestamp.DeepCopy()
			kept.Spec.Volumes = volumes
			kept.Status.PodIP = pod.Status.PodIP
			kept.Status.Phase = pod.Status.Phase
			kept.Annotations = withGangRecords(kept.Annotations, pod.Annotations)

			if IsDaemonSetOwned(pod.OwnerReferences) {
				kept.OwnerReferences = []metav1.OwnerReference{{Kind: "DaemonSet"}}
			}
		}

		return kept, nil
	}
}

// podLabels returns the labels of keys, in a map of their own, or nil when the pod has none of them.
// NVSentinel: node-drainer/pkg/informers/informers.go: drainEligiblePodCacheObject
func podLabels(labels map[string]string, keys []string) map[string]string {
	var kept map[string]string

	for _, key := range keys {
		if value, exists := labels[key]; exists {
			if kept == nil {
				kept = make(map[string]string)
			}

			kept[key] = value
		}
	}

	return kept
}

// deviceAnnotation returns only the annotation of the devices of the pod, or nil when the pod has none.
// NVSentinel: node-drainer/pkg/informers/informers.go: drainEligiblePodCacheObject
func deviceAnnotation(annotations map[string]string) map[string]string {
	if podDevices, exists := annotations[devices.PodDeviceAnnotationName]; exists {
		return map[string]string{devices.PodDeviceAnnotationName: podDevices}
	}

	return nil
}

// withGangRecords returns kept, a map of the cache, with the records of the webhook in annotations.
func withGangRecords(kept, annotations map[string]string) map[string]string {
	for _, key := range gangRecords {
		value, found := annotations[key]
		if !found {
			continue
		}

		if kept == nil {
			kept = map[string]string{}
		}

		kept[key] = value
	}

	return kept
}

// ownerKinds returns the kind and the controller flag of each owner, in references of their own.
// NVSentinel: node-drainer/pkg/informers/informers.go: drainEligiblePodCacheObject
func ownerKinds(owners []metav1.OwnerReference) []metav1.OwnerReference {
	kept := make([]metav1.OwnerReference, len(owners))
	for idx, owner := range owners {
		kept[idx] = metav1.OwnerReference{Kind: owner.Kind}

		if owner.Controller != nil {
			kept[idx].Controller = new(*owner.Controller)
		}
	}

	return kept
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

// gangVolume keeps only the gang volume, with only its name and the name of its ConfigMap, or nil with none.
// NVSentinel: preflight/pkg/controller/cache.go: gangConfigVolumesForCache
func gangVolume(volumes []corev1.Volume) []corev1.Volume {
	for _, volume := range volumes {
		if volume.Name != GangConfigVolumeName {
			continue
		}

		cached := corev1.Volume{Name: volume.Name}
		if volume.ConfigMap != nil {
			cached.ConfigMap = &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: volume.ConfigMap.Name},
			}
		}

		return []corev1.Volume{cached}
	}

	return nil
}
