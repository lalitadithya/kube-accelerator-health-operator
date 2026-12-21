package cache

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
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
func transformPod(pod *corev1.Pod, podLabelKeys ...string) *corev1.Pod {
	transformed, err := podTransform(podLabelKeys)(pod)
	Expect(err).NotTo(HaveOccurred())

	cached, ok := transformed.(*corev1.Pod)
	Expect(ok).To(BeTrue())

	return cached
}

var _ = Describe("The transform of the pods, which the drains read", func() {
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformDetectsDaemonSetOwners
	It("keeps only the identity of a pod of a DaemonSet, so the pod stays out of the node index", func() {
		pod := richPod("workload", "daemon", "node-a")
		pod.OwnerReferences = []metav1.OwnerReference{
			{Kind: "ReplicaSet", Name: "replica"},
			{Kind: "DaemonSet", Name: "daemon"},
		}

		cached := transformPod(pod)
		Expect(cached.Name).To(Equal(pod.Name))
		Expect(cached.Namespace).To(Equal(pod.Namespace))
		Expect(cached.UID).To(Equal(pod.UID))
		Expect(cached.ResourceVersion).To(Equal(pod.ResourceVersion))
		Expect(cached.Spec.NodeName).To(BeEmpty())
		Expect(cached.OwnerReferences).To(BeEmpty())
		Expect(IsDaemonSetOwned(pod.OwnerReferences)).To(BeTrue())
	})

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformRetainsDrainFieldsOnly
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

	// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestExcludedPodTransform_PodPolicyLabels_PreservesOnlyRequiredKeys
	It("keeps only the labels that the pod policies read, in a map of its own", func() {
		pod := richPod("workload", "worker", "node-a")
		pod.Labels = map[string]string{"drain": "immediate", "team": "training", "unrelated": "discard"}

		cached := transformPod(pod, "drain", "team", "absent")
		Expect(cached.Labels).To(Equal(map[string]string{"drain": "immediate", "team": "training"}))

		cached.Labels["drain"] = "completion"
		Expect(pod.Labels).To(HaveKeyWithValue("drain", "immediate"), "the cache must not alias the labels of the pod")
	})

	// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestExcludedPodTransform_OwnerReferences_PreservesControllerFlag
	It("keeps the kind and the controller flag of each owner, in references of its own", func() {
		pod := richPod("workload", "worker", "node-a")
		pod.OwnerReferences = []metav1.OwnerReference{
			{APIVersion: "v1", Kind: "ConfigMap", Name: "settings", UID: "settings-uid"},
			{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "db", UID: "db-uid", Controller: new(true)},
		}

		cached := transformPod(pod)
		Expect(cached.OwnerReferences).To(Equal([]metav1.OwnerReference{
			{Kind: "ConfigMap"},
			{Kind: "StatefulSet", Controller: new(true)},
		}))
		Expect(metav1.GetControllerOfNoCopy(cached).Kind).To(Equal("StatefulSet"))

		*cached.OwnerReferences[1].Controller = false
		Expect(*pod.OwnerReferences[1].Controller).To(BeTrue(), "the cache must not alias the owner references")
	})
})

// gangPodOf returns pod as a pod of a gang: the webhook added the gang volume, and the pod has a group and an IP.
func gangPodOf(pod *corev1.Pod) *corev1.Pod {
	group := "training"
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "scratch"}, corev1.Volume{
		Name: GangConfigVolumeName, VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: "peers"}, Optional: new(true)}}})
	pod.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: &group}
	pod.Status.PodIP = "10.0.0.1"

	return pod
}

var _ = Describe("The Pod transform", func() {
	DescribeTable("keeps of a pod that a drain can move the fields that the controllers read",
		func(field func(*corev1.Pod) any) {
			pod := gangPodOf(richPod("workload", "worker", "node-a"))
			pod.Labels = map[string]string{"drain": "immediate", "other": "x"}

			cached := transformPod(pod.DeepCopy(), "drain")
			Expect(field(cached)).To(Equal(field(pod)))
		},
		Entry("the identity, needed by drainer and lifecycle", func(p *corev1.Pod) any {
			return []any{p.Name, p.Namespace, p.UID, p.ResourceVersion}
		}),
		Entry("the labels of the pod policies, needed by drainer", func(p *corev1.Pod) any {
			return p.Labels["drain"]
		}),
		Entry("the annotation of the devices, needed by drainer", func(p *corev1.Pod) any {
			return p.Annotations[devices.PodDeviceAnnotationName]
		}),
		Entry("the kind and the controller flag of each owner, needed by drainer", func(p *corev1.Pod) any {
			kinds := []any{}
			for _, owner := range p.OwnerReferences {
				kinds = append(kinds, owner.Kind, owner.Controller)
			}

			return kinds
		}),
		Entry("the deletion time, needed by drainer", func(p *corev1.Pod) any { return p.DeletionTimestamp }),
		Entry("the node, needed by drainer and lifecycle", func(p *corev1.Pod) any { return p.Spec.NodeName }),
		Entry("the grace period, needed by drainer", func(p *corev1.Pod) any {
			return p.Spec.TerminationGracePeriodSeconds
		}),
		Entry("the name and the limits of each container, needed by drainer", func(p *corev1.Pod) any {
			limits := []any{}
			for _, container := range append(p.Spec.InitContainers, p.Spec.Containers...) {
				limits = append(limits, container.Name, container.Resources.Limits)
			}

			return limits
		}),
		Entry("the resource claims and their statuses, needed by drainer", func(p *corev1.Pod) any {
			return []any{p.Spec.ResourceClaims, p.Status.ResourceClaimStatuses, p.Status.ExtendedResourceClaimStatus}
		}),
		Entry("the phase, needed by drainer", func(p *corev1.Pod) any { return p.Status.Phase }),
		Entry("the condition Ready, needed by drainer", func(p *corev1.Pod) any {
			for _, condition := range p.Status.Conditions {
				if condition.Type == corev1.PodReady {
					return []any{condition.Status, condition.LastTransitionTime}
				}
			}

			return nil
		}),
		Entry("the ConfigMap of the gang volume, needed by lifecycle", func(p *corev1.Pod) any {
			for _, volume := range p.Spec.Volumes {
				if volume.Name == GangConfigVolumeName {
					return volume.ConfigMap.Name
				}
			}

			return nil
		}),
		Entry("the group of the gang, needed by lifecycle", func(p *corev1.Pod) any { return p.Spec.SchedulingGroup }),
		Entry("the IP of the pod, needed by lifecycle", func(p *corev1.Pod) any { return p.Status.PodIP }),
	)

	It("keeps of a pod of a gang that a DaemonSet owns only the identity, the gang fields and the owner kind", func() {
		pod := gangPodOf(richPod("workload", "agent", "node-a"))
		pod.OwnerReferences = []metav1.OwnerReference{{Kind: "DaemonSet", Name: "agent", UID: "agent-uid"}}

		cached := transformPod(pod.DeepCopy())
		Expect(cached).To(Equal(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: "workload", UID: pod.UID, ResourceVersion: "11",
				OwnerReferences: []metav1.OwnerReference{{Kind: "DaemonSet"}}},
			Spec: corev1.PodSpec{NodeName: "node-a", SchedulingGroup: pod.Spec.SchedulingGroup,
				Volumes: []corev1.Volume{{Name: GangConfigVolumeName, VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{
						Name: "peers"}}}}}},
			Status: corev1.PodStatus{PodIP: "10.0.0.1"},
		}))
		Expect(IsDaemonSetOwned(cached.OwnerReferences)).To(BeTrue(), "the node index must not hold the pod")
	})
})

var _ = Describe("The cache, with its field index of the pods", func() {
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestInformerTransformsIntegrateWithIndexes
	It("indexes only the pods that a drain can move, with the fields that the transforms keep", func(ctx SpecContext) {
		namespace := createNamespace(ctx)
		nodeName := uniqueName("node")

		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: map[string]string{"large": "x"}}}
		Expect(env.Client.Create(ctx, node)).To(Succeed())
		DeferCleanup(func(ctx context.Context) { Expect(env.Client.Delete(ctx, node)).To(Succeed()) })

		daemon := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "daemon", Namespace: namespace,
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "daemon",
					UID: "daemon-uid"}}},
			Spec: corev1.PodSpec{NodeName: nodeName,
				Containers: []corev1.Container{{Name: "c", Image: "daemon:latest"}}},
		}
		eligible := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "eligible", Namespace: namespace},
			Spec: corev1.PodSpec{NodeName: nodeName,
				Containers: []corev1.Container{{Name: "c", Image: "workload:latest"}}},
		}

		for _, pod := range []*corev1.Pod{daemon, eligible} {
			Expect(env.Client.Create(ctx, pod)).To(Succeed())
			DeferCleanup(forceDelete, pod.Namespace, pod.Name)
		}

		options := OptionsFor(nodecache.NewPruningKeys(), nil)
		options.Scheme = env.Scheme

		podCache, err := ctrlcache.New(env.Config, options)
		Expect(err).NotTo(HaveOccurred())
		Expect(Setup(ctx, podCache, nil)).To(Succeed())

		cacheCtx, cancel := context.WithCancel(context.Background())
		DeferCleanup(cancel)

		go func() {
			defer GinkgoRecover()
			Expect(podCache.Start(cacheCtx)).To(Succeed())
		}()

		Expect(podCache.WaitForCacheSync(ctx)).To(BeTrue())

		Eventually(func(g Gomega) {
			indexed := &corev1.PodList{}
			g.Expect(podCache.List(ctx, indexed, client.MatchingFields{NodeIndex: nodeName})).To(Succeed())
			g.Expect(indexed.Items).To(HaveLen(1))
			g.Expect(indexed.Items[0].Name).To(Equal("eligible"))
			g.Expect(indexed.Items[0].Spec.NodeName).To(Equal(nodeName))
			g.Expect(indexed.Items[0].Spec.Containers[0].Image).To(BeEmpty())

			cachedDaemon := &corev1.Pod{}
			g.Expect(podCache.Get(ctx, client.ObjectKeyFromObject(daemon), cachedDaemon)).To(Succeed())
			g.Expect(cachedDaemon.Spec.NodeName).To(BeEmpty())
		}).WithContext(ctx).Should(Succeed())

		cachedNode := &corev1.Node{}
		Expect(podCache.Get(ctx, client.ObjectKey{Name: nodeName}, cachedNode)).To(Succeed())
		Expect(cachedNode.UID).To(Equal(node.UID))
		Expect(cachedNode.ResourceVersion).To(Equal(node.ResourceVersion))
		Expect(cachedNode.Labels).To(BeEmpty())
	})
})
