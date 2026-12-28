package cache

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	extensionsv1beta1 "k8s.io/api/extensions/v1beta1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// gpuKinds are the device kinds of the specs of the pods: the GPUs of a device plugin.
var gpuKinds = incidentv1alpha1.DeviceKinds{
	"gpu": {
		Devices: []incidentv1alpha1.DeviceSource{
			{ResourceNames: []string{"nvidia.com/gpu"}},
		},
	},
}

// gpuLimit is a limit of one GPU of the device plugin.
func gpuLimit() corev1.ResourceList {
	return corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
}

// cpuLimit is a limit of one CPU, which is not a device.
func cpuLimit() corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}
}

// richPod returns a pod with each field that the pod transform keeps or drops.
// NVSentinel: node-drainer/pkg/informers/informers_test.go: richDrainEligiblePod
func richPod(namespace, name, nodeName string) *corev1.Pod {
	deletionTimestamp := metav1.NewTime(time.Now().Add(-time.Minute))
	gpuAndCPU := gpuLimit()
	gpuAndCPU[corev1.ResourceCPU] = resource.MustParse("2")

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       namespace,
			UID:             types.UID(namespace + "-" + name),
			ResourceVersion: "11",
			Labels:          map[string]string{"app": name, incidentv1alpha1.ValidationTestLabel: "true"},
			Annotations: map[string]string{
				devices.PodDeviceAnnotationName: `{"devices":{"nvidia.com/gpu":["GPU-1"]}}`,
				"unrelated":                     "discard",
			},
			OwnerReferences:   []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "owner"}},
			Finalizers:        []string{"example.com/finalizer"},
			CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
			DeletionTimestamp: &deletionTimestamp,
		},
		Spec: corev1.PodSpec{
			NodeName:                      nodeName,
			TerminationGracePeriodSeconds: new(int64(60)),
			InitContainers: []corev1.Container{
				{
					Name:  "init",
					Image: "init:latest",
					Resources: corev1.ResourceRequirements{
						Limits:   gpuLimit(),
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
					},
				},
				{
					Name:      "setup",
					Image:     "setup:latest",
					Resources: corev1.ResourceRequirements{Limits: cpuLimit()},
				},
			},
			Containers: []corev1.Container{
				{
					Name:  "workload",
					Image: "workload:latest",
					Resources: corev1.ResourceRequirements{
						Limits:   gpuAndCPU,
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
					},
				},
				{
					Name:      "sidecar",
					Image:     "sidecar:latest",
					Resources: corev1.ResourceRequirements{Limits: cpuLimit()},
				},
			},
			ResourceClaims: []corev1.PodResourceClaim{{Name: "gpu", ResourceClaimTemplateName: new("gpu-template")}},
		},
		Status: corev1.PodStatus{
			Phase:   corev1.PodRunning,
			Reason:  "Evicted",
			Message: "The node was low on memory.",
			ResourceClaimStatuses: []corev1.PodResourceClaimStatus{{
				Name:              "gpu",
				ResourceClaimName: new("eligible-gpu"),
			}},
			ExtendedResourceClaimStatus: &corev1.PodExtendedResourceClaimStatus{
				RequestMappings: []corev1.ContainerExtendedResourceRequest{{
					ContainerName: "workload",
					ResourceName:  "nvidia.com/gpu",
					RequestName:   "container-0-request-0",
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

// keptRichPod returns what the pod transform keeps of the richPod pod: the fields of the drains and of the validation.
func keptRichPod(pod *corev1.Pod) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              pod.Name,
			Namespace:         pod.Namespace,
			UID:               pod.UID,
			ResourceVersion:   "11",
			CreationTimestamp: pod.CreationTimestamp,
			DeletionTimestamp: pod.DeletionTimestamp.DeepCopy(),
			Labels:            map[string]string{incidentv1alpha1.ValidationTestLabel: "true"},
			Annotations: map[string]string{
				devices.PodDeviceAnnotationName: `{"devices":{"nvidia.com/gpu":["GPU-1"]}}`,
			},
			OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "owner"}},
		},
		Spec: corev1.PodSpec{
			NodeName: pod.Spec.NodeName,
			Containers: []corev1.Container{{
				Name:      "workload",
				Resources: corev1.ResourceRequirements{Limits: gpuLimit()},
			}},
			InitContainers: []corev1.Container{{
				Name:      "init",
				Resources: corev1.ResourceRequirements{Limits: gpuLimit()},
			}},
			ResourceClaims: []corev1.PodResourceClaim{{
				Name:                      "gpu",
				ResourceClaimTemplateName: new("gpu-template"),
			}},
		},
		Status: corev1.PodStatus{
			Phase:   corev1.PodRunning,
			Reason:  pod.Status.Reason,
			Message: pod.Status.Message,
			ResourceClaimStatuses: []corev1.PodResourceClaimStatus{
				{Name: "gpu", ResourceClaimName: new("eligible-gpu")},
			},
			ExtendedResourceClaimStatus: &corev1.PodExtendedResourceClaimStatus{
				RequestMappings: []corev1.ContainerExtendedResourceRequest{{
					ContainerName: "workload",
					ResourceName:  "nvidia.com/gpu",
					RequestName:   "container-0-request-0",
				}},
				ResourceClaimName: "eligible-extended-resources-abc12",
			},
			Conditions: []corev1.PodCondition{{
				Type:               corev1.PodReady,
				Status:             corev1.ConditionTrue,
				LastTransitionTime: pod.Status.Conditions[0].LastTransitionTime,
			}},
		},
	}
}

// transformPod runs the transform of the pods for gpuKinds on a copy of pod, and returns the cached pod.
func transformPod(pod *corev1.Pod) *corev1.Pod {
	transformed, err := podTransform(nil, gpuKinds)(pod.DeepCopy())
	Expect(err).NotTo(HaveOccurred())

	cached, ok := transformed.(*corev1.Pod)
	Expect(ok).To(BeTrue())

	return cached
}

var _ = Describe("The transform of the pods, which the drains read", func() {
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformRetainsDrainFieldsOnly
	// NVSentinel: preflight/pkg/controller/cache_test.go: TestTransformPodForCache_InactiveNamespace_ReturnsStub
	It("keeps only the fields that the drains and the validation of a test pod read, and of the containers only the "+
		"limits of the device resources",
		func() {
			pod := richPod("workload", "eligible", "node-a")

			cached := transformPod(pod)
			Expect(cached).NotTo(BeIdenticalTo(pod))
			Expect(cached).To(Equal(keptRichPod(pod)))

			workloadPod := pod.DeepCopy()
			delete(workloadPod.Labels, incidentv1alpha1.ValidationTestLabel)

			keptWorkload := keptRichPod(pod)
			keptWorkload.Labels = nil
			keptWorkload.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet"}}
			keptWorkload.CreationTimestamp = metav1.Time{}
			keptWorkload.Status.Reason = ""
			keptWorkload.Status.Message = ""
			Expect(transformPod(workloadPod)).To(Equal(keptWorkload), "a pod that is not of a test")

			noResource, err := podTransform(nil, nil)(pod.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(noResource.(*corev1.Pod).Spec.Containers).To(BeNil(), "with no device resource")
			Expect(noResource.(*corev1.Pod).Spec.InitContainers).To(BeNil(), "with no device resource")
		})

	// NVSentinel: preflight/pkg/controller/cache_test.go: TestTransformPodForCacheRetainsRequiredFields
	It("keeps of a pod of a gang its gang volume, its IP, the label and the records of the webhook, with what the "+
		"drains read",
		func() {
			records := map[string]string{
				incidentv1alpha1.PreflightRuleAnnotation:     "gpu-nodes/gangs",
				incidentv1alpha1.PreflightPodGroupAnnotation: "train",
				incidentv1alpha1.PreflightChecksAnnotation:   "nccl-allreduce",
			}

			pod := richPod("team-a", "worker-0", "node-a")
			pod.Status.PodIP = "10.0.0.1"
			pod.Spec.Volumes = []corev1.Volume{
				{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				{
					Name: GangConfigVolumeName,
					VolumeSource: corev1.VolumeSource{
						ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{Name: "preflight-gang"},
							Optional:             new(true),
						},
					},
				},
			}

			for key, value := range records {
				pod.Annotations[key] = value
			}

			pod.Labels[incidentv1alpha1.PreflightLabel] = "true"

			kept := keptRichPod(pod)
			kept.Labels[incidentv1alpha1.PreflightLabel] = "true"

			for key, value := range records {
				kept.Annotations[key] = value
			}

			kept.Spec.Volumes = []corev1.Volume{{
				Name: GangConfigVolumeName,
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: "preflight-gang"},
					},
				},
			}}
			kept.Status.PodIP = "10.0.0.1"

			Expect(transformPod(pod)).To(Equal(kept))
		})

	It("selects no pod with the label pod-template-generation, which Kubernetes sets on each DaemonSet pod", func() {
		selector := byObjectOf(OptionsFor(nodecache.NewPruningKeys(), nil, nil), &corev1.Pod{}).Label

		daemonSetPodLabels := labels.Set{extensionsv1beta1.DaemonSetTemplateGenerationKey: "3", "app": "agent"}

		Expect(selector.Matches(daemonSetPodLabels)).To(BeFalse(), "a DaemonSet pod")
		Expect(selector.Matches(labels.Set{"app": "trainer"})).To(BeTrue(), "a pod of another owner")
	})
})
