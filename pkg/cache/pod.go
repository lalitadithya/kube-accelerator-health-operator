package cache

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// GangConfigVolumeName is the name of the volume with the ConfigMap of the peers that the webhook adds to a gang pod.
// NVSentinel: preflight/pkg/gang/types/types.go: GangConfigVolumeName
const GangConfigVolumeName = "accelerator-health-gang-config"

// gangRecords are the annotations of the records that the webhook writes on a gang pod.
var gangRecords = []string{
	incidentv1alpha1.PreflightRuleAnnotation,
	incidentv1alpha1.PreflightPodGroupAnnotation,
	incidentv1alpha1.PreflightChecksAnnotation,
}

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
	for _, volume := range pod.Spec.Volumes {
		if volume.Name == GangConfigVolumeName {
			return true
		}
	}

	return false
}

// GangConfigMap returns the name of the ConfigMap of the gang volume of the pod, or "" when the pod has none.
// NVSentinel: preflight/pkg/controller/gang_controller.go: webhookConfigMapName
func GangConfigMap(pod *corev1.Pod) string {
	for _, volume := range pod.Spec.Volumes {
		if volume.Name == GangConfigVolumeName && volume.ConfigMap != nil {
			return volume.ConfigMap.Name
		}
	}

	return ""
}

// podTransform returns the transform that keeps of a Pod what any controller reads, for podLabelKeys and kinds.
// NVSentinel: node-drainer/pkg/informers/informers.go: excludedPodTransform
// NVSentinel: preflight/pkg/controller/cache.go: podTransformForCache
func podTransform(podLabelKeys []string, kinds incidentv1alpha1.DeviceKinds) toolscache.TransformFunc {
	resourceNames := kinds.AllDevices().ResourceNames()

	return func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return nil, fmt.Errorf("expected a Pod, got %T", obj)
		}

		// needed by drainer, logcollector and preflight: the identity, the node, the phase and the deletion
		kept := &corev1.Pod{
			TypeMeta: pod.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{
				Name:              pod.Name,
				Namespace:         pod.Namespace,
				UID:               pod.UID,
				ResourceVersion:   pod.ResourceVersion,
				DeletionTimestamp: pod.DeletionTimestamp.DeepCopy(),
			},
			Spec:   corev1.PodSpec{NodeName: pod.Spec.NodeName},
			Status: corev1.PodStatus{Phase: pod.Status.Phase},
		}

		// needed by drainer: the pod selectors, the devices, the owner kinds and the readiness
		kept.Labels = podLabels(pod.Labels, podLabelKeys)
		kept.Annotations = deviceAnnotation(pod.Annotations)
		kept.OwnerReferences = ownerKinds(pod.OwnerReferences)
		kept.Status.Conditions = trimPodReadyConditions(pod.Status.Conditions)

		// needed by drainer: the device limits of the containers, and the claims
		kept.Spec.Containers = trimContainers(pod.Spec.Containers, resourceNames)
		kept.Spec.InitContainers = trimContainers(pod.Spec.InitContainers, resourceNames)
		kept.Spec.ResourceClaims = pod.Spec.ResourceClaims
		kept.Status.ResourceClaimStatuses = pod.Status.ResourceClaimStatuses
		kept.Status.ExtendedResourceClaimStatus = pod.Status.ExtendedResourceClaimStatus

		// needed by logcollector: the label and the creation time of a log collector pod
		if value, found := pod.Labels[incidentv1alpha1.LogCollectorLabel]; found {
			if kept.Labels == nil {
				kept.Labels = map[string]string{}
			}

			kept.Labels[incidentv1alpha1.LogCollectorLabel] = value
			kept.CreationTimestamp = pod.CreationTimestamp
		}

		// needed by drainer: the label of a test pod of a ValidationRequest
		kept.Labels = withLabel(kept.Labels, pod.Labels, incidentv1alpha1.ValidationTestLabel)

		// needed by validation: the controller, the create and the end of a test pod
		if _, isTestPod := pod.Labels[incidentv1alpha1.ValidationTestLabel]; isTestPod {
			kept.OwnerReferences = pod.OwnerReferences
			kept.CreationTimestamp = pod.CreationTimestamp
			kept.Status.Reason = pod.Status.Reason
			kept.Status.Message = pod.Status.Message
		}

		// needed by preflight: the gang volume, the IP, the label and the records of the webhook of a pod of a gang
		if volumes := gangVolume(pod.Spec.Volumes); len(volumes) > 0 {
			kept.Spec.Volumes = volumes
			kept.Status.PodIP = pod.Status.PodIP
			kept.Labels = withLabel(kept.Labels, pod.Labels, incidentv1alpha1.PreflightLabel)
			kept.Annotations = withGangRecords(kept.Annotations, pod.Annotations)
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

// withLabel returns kept, a map of the cache, with the label key of labels when the pod has it.
func withLabel(kept, labels map[string]string, key string) map[string]string {
	value, found := labels[key]
	if !found {
		return kept
	}

	if kept == nil {
		kept = map[string]string{}
	}

	kept[key] = value

	return kept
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

// trimContainers keeps the name and the limits of resourceNames of each container with such a limit.
// NVSentinel: node-drainer/pkg/informers/informers.go: trimContainers
func trimContainers(containers []corev1.Container, resourceNames []string) []corev1.Container {
	var cached []corev1.Container

	for _, container := range containers {
		var limits corev1.ResourceList

		for _, name := range resourceNames {
			quantity, found := container.Resources.Limits[corev1.ResourceName(name)]
			if !found {
				continue
			}

			if limits == nil {
				limits = corev1.ResourceList{}
			}

			limits[corev1.ResourceName(name)] = quantity.DeepCopy()
		}

		if limits != nil {
			cached = append(cached, corev1.Container{
				Name:      container.Name,
				Resources: corev1.ResourceRequirements{Limits: limits},
			})
		}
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
