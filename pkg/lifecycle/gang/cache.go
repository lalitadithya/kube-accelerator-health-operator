package gang

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

// GangConfigVolumeName is the name of the volume that the preflight webhook
// adds to the pods of a gang. The volume holds the ConfigMap of the peers of
// the gang.
// NVSentinel: preflight/pkg/gang/types/types.go: GangConfigVolumeName
const GangConfigVolumeName = "accelerator-health-gang-config"

// TransformPod reduces the memory of the cluster-wide Pod informer. A gang pod
// keeps only the fields that the gang controller reads. Any other pod keeps
// only the identity fields that the informer needs. The gang volume, which
// only the webhook adds, marks a gang pod. NVSentinel uses the namespaces that
// enable preflight in its place. The gang discovery of NVSentinel also reads
// the labels, the annotations, the phase and the deletion time of a gang pod.
// This scaffold has no gang discovery yet, so the cache drops them.
// NVSentinel: preflight/pkg/controller/cache.go: podTransformForCache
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

// gangConfigVolumesForCache keeps the name of the gang volume and the name of
// its ConfigMap, which the gang controller reads.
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

// stubTypedPod reduces a pod that is not a gang pod to the identity fields
// that the informer needs.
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
