package gang

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

// GangConfigVolumeName is the volume that the preflight webhook will add to
// the pods of a gang, with the ConfigMap of the peers of the gang.
const GangConfigVolumeName = "accelerator-health-gang-config"

// TransformPod reduces the memory of the cluster-wide Pod informer, as the
// pod cache of the preflight of NVSentinel does. A gang pod keeps only the
// fields that the gang controller reads. Any other pod is reduced to the
// identity fields that the informer needs to track it. The preflight of
// NVSentinel keeps the gang fields of each pod of the namespaces that enable
// preflight. Here the gang volume, which only the webhook adds, decides.
func TransformPod() cache.TransformFunc {
	return func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return nil, fmt.Errorf("expected Pod cache object, got %T", obj)
		}

		if hasGangConfigVolume(pod) {
			return transformTypedPod(pod), nil
		}

		return stubTypedPod(pod), nil
	}
}

func transformTypedPod(pod *corev1.Pod) *corev1.Pod {
	objectMeta := pod.ObjectMeta
	spec := pod.Spec
	status := pod.Status

	pod.TypeMeta = metav1.TypeMeta{}
	pod.ObjectMeta = metav1.ObjectMeta{
		Name:              objectMeta.Name,
		Namespace:         objectMeta.Namespace,
		UID:               objectMeta.UID,
		ResourceVersion:   objectMeta.ResourceVersion,
		DeletionTimestamp: objectMeta.DeletionTimestamp,
		Annotations:       objectMeta.Annotations,
		Labels:            objectMeta.Labels,
	}
	pod.Spec = corev1.PodSpec{
		NodeName:        spec.NodeName,
		Volumes:         gangConfigVolumesForCache(spec.Volumes),
		SchedulingGroup: spec.SchedulingGroup,
	}
	pod.Status = corev1.PodStatus{
		Phase: status.Phase,
		PodIP: status.PodIP,
	}

	return pod
}

// gangConfigVolumesForCache keeps the injected gang volume identity and the
// ConfigMap name used by reconciliation.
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

// stubTypedPod reduces a pod that is not a gang pod to the minimum identity
// fields needed by the informer to track the object.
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
