package cache

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// gpuLimit is a limit of one GPU of the device plugin of NVIDIA.
func gpuLimit() corev1.ResourceList {
	return corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
}

// richPod returns a pod with every field that the pod transform keeps or drops: the richDrainEligiblePod of NVSentinel.
func richPod(namespace, name, nodeName string) *corev1.Pod {
	deletionTimestamp := metav1.NewTime(time.Now().Add(-time.Minute))

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       namespace,
			UID:             types.UID(namespace + "-" + name),
			ResourceVersion: "11",
			Labels:          map[string]string{"app": name},
			Annotations: map[string]string{
				devices.PodDeviceAnnotationName: `{"devices":{"nvidia.com/gpu":["GPU-1"]}}`,
				"unrelated":                     "discard",
			},
			OwnerReferences:   []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "owner"}},
			Finalizers:        []string{"example.com/finalizer"},
			DeletionTimestamp: &deletionTimestamp,
		},
		Spec: corev1.PodSpec{
			NodeName:                      nodeName,
			TerminationGracePeriodSeconds: new(int64(60)),
			InitContainers: []corev1.Container{{
				Name:  "init",
				Image: "init:latest",
				Resources: corev1.ResourceRequirements{
					Limits:   gpuLimit(),
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
				},
			}},
			Containers: []corev1.Container{{
				Name:  "workload",
				Image: "workload:latest",
				Resources: corev1.ResourceRequirements{
					Limits:   gpuLimit(),
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
				},
			}},
			ResourceClaims: []corev1.PodResourceClaim{{Name: "gpu", ResourceClaimTemplateName: new("gpu-template")}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ResourceClaimStatuses: []corev1.PodResourceClaimStatus{{Name: "gpu",
				ResourceClaimName: new("eligible-gpu")}},
			ExtendedResourceClaimStatus: &corev1.PodExtendedResourceClaimStatus{
				RequestMappings: []corev1.ContainerExtendedResourceRequest{{
					ContainerName: "workload", ResourceName: "nvidia.com/gpu", RequestName: "container-0-request-0",
				}},
				ResourceClaimName: "eligible-extended-resources-abc12",
			},
			Conditions: []corev1.PodCondition{
				{
					Type:               corev1.PodReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute)),
				},
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
			},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "workload", Ready: true}},
		},
	}
}

// transformPod runs the transform of the pods on pod, and returns the cached pod.
func transformPod(pod *corev1.Pod) *corev1.Pod {
	transformed, err := podTransform(nil)(pod)
	Expect(err).NotTo(HaveOccurred())

	cached, ok := transformed.(*corev1.Pod)
	Expect(ok).To(BeTrue())

	return cached
}

var _ = Describe("The transform of the pods, which the drains read", func() {
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformRetainsDrainFieldsOnly
	// NVSentinel: preflight/pkg/controller/cache_test.go: TestTransformPodForCache_InactiveNamespace_ReturnsStub
	It("keeps only the fields that the drains read", func() {
		pod := richPod("workload", "eligible", "node-a")

		cached := transformPod(pod)
		Expect(cached).NotTo(BeIdenticalTo(pod))
		Expect(cached).To(Equal(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "eligible",
				Namespace:         "workload",
				UID:               types.UID("workload-eligible"),
				ResourceVersion:   "11",
				DeletionTimestamp: pod.DeletionTimestamp.DeepCopy(),
				Annotations: map[string]string{
					devices.PodDeviceAnnotationName: `{"devices":{"nvidia.com/gpu":["GPU-1"]}}`,
				},
				OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet"}},
			},
			Spec: corev1.PodSpec{
				NodeName:                      "node-a",
				TerminationGracePeriodSeconds: new(int64(60)),
				Containers: []corev1.Container{{
					Name:      "workload",
					Resources: corev1.ResourceRequirements{Limits: gpuLimit()},
				}},
				InitContainers: []corev1.Container{{
					Name:      "init",
					Resources: corev1.ResourceRequirements{Limits: gpuLimit()},
				}},
				ResourceClaims: []corev1.PodResourceClaim{{Name: "gpu",
					ResourceClaimTemplateName: new("gpu-template")}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ResourceClaimStatuses: []corev1.PodResourceClaimStatus{
					{Name: "gpu", ResourceClaimName: new("eligible-gpu")},
				},
				ExtendedResourceClaimStatus: &corev1.PodExtendedResourceClaimStatus{
					RequestMappings: []corev1.ContainerExtendedResourceRequest{{
						ContainerName: "workload", ResourceName: "nvidia.com/gpu", RequestName: "container-0-request-0",
					}},
					ResourceClaimName: "eligible-extended-resources-abc12",
				},
				Conditions: []corev1.PodCondition{{
					Type:               corev1.PodReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: pod.Status.Conditions[0].LastTransitionTime,
				}},
			},
		}))
	})

	// NVSentinel: preflight/pkg/controller/cache_test.go: TestTransformPodForCacheRetainsRequiredFields
	It("keeps of a pod of a gang its gang volume, its IP, its phase, its deletion and the records of the webhook",
		func() {
			records := map[string]string{
				v1alpha1.PreflightRuleAnnotation:     "gpu-nodes/gangs",
				v1alpha1.PreflightPodGroupAnnotation: "train",
				v1alpha1.PreflightChecksAnnotation:   "nccl-allreduce",
			}

			pod := richPod("team-a", "worker-0", "node-a")
			pod.OwnerReferences = []metav1.OwnerReference{{Kind: "DaemonSet", Name: "agent"}}
			pod.Annotations = map[string]string{"unrelated": "discard"}
			pod.Status.PodIP = "10.0.0.1"
			pod.Spec.Volumes = []corev1.Volume{
				{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				{Name: GangConfigVolumeName, VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "preflight-gang"},
					Optional:             new(true)}}},
			}

			for key, value := range records {
				pod.Annotations[key] = value
			}

			Expect(transformPod(pod)).To(Equal(&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "worker-0",
					Namespace:         "team-a",
					UID:               types.UID("team-a-worker-0"),
					ResourceVersion:   "11",
					DeletionTimestamp: pod.DeletionTimestamp.DeepCopy(),
					Annotations:       records,
					OwnerReferences:   []metav1.OwnerReference{{Kind: "DaemonSet"}},
				},
				Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: GangConfigVolumeName,
					VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: "preflight-gang"}}}}}},
				Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1"},
			}))
		})
})
