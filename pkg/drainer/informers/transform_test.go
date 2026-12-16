package informers

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// gpuLimit is a limit of one GPU of the device plugin of NVIDIA.
func gpuLimit() corev1.ResourceList {
	return corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
}

// richPod returns a pod with every field that the transform of the pods keeps or drops: the richDrainEligiblePod of
// NVSentinel.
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
			Phase:                 corev1.PodRunning,
			ResourceClaimStatuses: []corev1.PodResourceClaimStatus{{Name: "gpu", ResourceClaimName: new("eligible-gpu")}},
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
	transformed, err := PodTransform(podLabelKeys...)(pod)
	Expect(err).NotTo(HaveOccurred())

	cached, ok := transformed.(*corev1.Pod)
	Expect(ok).To(BeTrue())

	return cached
}

// transformNode runs the transform of the nodes with the given Node rule expressions on node, and returns the cached
// node.
func transformNode(node *corev1.Node, expressions ...string) *corev1.Node {
	transformed, err := NodeTransform(NodeFieldsWithRules(expressions))(node)
	Expect(err).NotTo(HaveOccurred())

	cached, ok := transformed.(*corev1.Node)
	Expect(ok).To(BeTrue())

	return cached
}

var _ = Describe("The transform of the pods", func() {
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
		Expect(isDaemonSetOwned(pod.OwnerReferences)).To(BeTrue())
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
				ResourceClaims: []corev1.PodResourceClaim{{Name: "gpu", ResourceClaimTemplateName: new("gpu-template")}},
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
	// The part about a pod of a system namespace does not apply: the drainer has no system namespaces, and a pod
	// policy with the mode Skip keeps such pods.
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

var _ = Describe("The transforms of the informers", func() {
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestInformerTransformsPassThroughUnknownObjects
	It("pass through an object that is not of their type", func() {
		tombstone := toolscache.DeletedFinalStateUnknown{Key: "workload/pod"}

		for _, transform := range []toolscache.TransformFunc{
			PodTransform(), NodeTransform(NodeFieldsWithRules(nil)), ResourceClaimTransform,
		} {
			transformed, err := transform(tombstone)
			Expect(err).NotTo(HaveOccurred())
			Expect(transformed).To(Equal(tombstone))
		}
	})
})

var _ = Describe("The transform of the ResourceClaims", func() {
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestResourceClaimTransform_FullClaim_RetainsDrainFieldsOnly
	It("keeps only the fields that the drains read", func() {
		claim := &resourcev1.ResourceClaim{
			TypeMeta: metav1.TypeMeta{Kind: "ResourceClaim", APIVersion: "resource.k8s.io/v1"},
			ObjectMeta: metav1.ObjectMeta{
				Name:            "gpu-claim",
				Namespace:       "workload",
				UID:             types.UID("claim-uid"),
				ResourceVersion: "7",
				Labels:          map[string]string{"app": "train"},
				Annotations:     map[string]string{"note": "dropped"},
				ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kube-scheduler"}},
			},
			Spec: resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{
				Requests: []resourcev1.DeviceRequest{
					{
						Name: "gpu",
						Exactly: &resourcev1.ExactDeviceRequest{
							DeviceClassName: "gpu.nvidia.com",
							Count:           2,
							Selectors: []resourcev1.DeviceSelector{
								{CEL: &resourcev1.CELDeviceSelector{Expression: "true"}},
							},
						},
					},
					{
						Name: "fallback",
						FirstAvailable: []resourcev1.DeviceSubRequest{
							{Name: "nic", DeviceClassName: "nic.example.com", Count: 1},
							{Name: "gpu", DeviceClassName: "gpu.nvidia.com", Count: 1},
						},
					},
				},
				Config: []resourcev1.DeviceClaimConfiguration{{Requests: []string{"gpu"}}},
			}},
			Status: resourcev1.ResourceClaimStatus{
				Allocation: &resourcev1.AllocationResult{
					Devices: resourcev1.DeviceAllocationResult{Results: []resourcev1.DeviceRequestAllocationResult{
						{Request: "gpu", Driver: "gpu.nvidia.com", Pool: "node-a", Device: "gpu-0"},
						{Request: "fallback/nic", Driver: "nic.example.com", Pool: "node-a", Device: "nic-0"},
					}},
					NodeSelector: &corev1.NodeSelector{},
				},
				ReservedFor: []resourcev1.ResourceClaimConsumerReference{{Resource: "pods", Name: "train-0"}},
				Devices: []resourcev1.AllocatedDeviceStatus{
					{Driver: "gpu.nvidia.com", Pool: "node-a", Device: "gpu-0"},
				},
			},
		}

		transformed, err := ResourceClaimTransform(claim)
		Expect(err).NotTo(HaveOccurred())
		Expect(transformed).NotTo(BeIdenticalTo(claim))
		Expect(transformed).To(Equal(&resourcev1.ResourceClaim{
			TypeMeta: metav1.TypeMeta{Kind: "ResourceClaim", APIVersion: "resource.k8s.io/v1"},
			ObjectMeta: metav1.ObjectMeta{
				Name:            "gpu-claim",
				Namespace:       "workload",
				UID:             types.UID("claim-uid"),
				ResourceVersion: "7",
			},
			Spec: resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{
				Requests: []resourcev1.DeviceRequest{
					{Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com"}},
					{FirstAvailable: []resourcev1.DeviceSubRequest{
						{DeviceClassName: "nic.example.com"},
						{DeviceClassName: "gpu.nvidia.com"},
					}},
				},
			}},
			Status: resourcev1.ResourceClaimStatus{
				Allocation: &resourcev1.AllocationResult{
					Devices: resourcev1.DeviceAllocationResult{Results: []resourcev1.DeviceRequestAllocationResult{
						{Request: "gpu", Driver: "gpu.nvidia.com"},
						{Request: "fallback/nic", Driver: "nic.example.com"},
					}},
				},
			},
		}))
	})

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestResourceClaimTransform_UnallocatedClaim_KeepsAllocationNil
	It("keeps a claim that is not allocated unallocated", func() {
		claim := &resourcev1.ResourceClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pending", Namespace: "workload"},
			Spec: resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{Requests: []resourcev1.DeviceRequest{{
				Name:    "gpu",
				Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com"},
			}}}},
		}

		transformed, err := ResourceClaimTransform(claim)
		Expect(err).NotTo(HaveOccurred())

		cached, ok := transformed.(*resourcev1.ResourceClaim)
		Expect(ok).To(BeTrue())
		Expect(cached.Status.Allocation).To(BeNil(), "an unallocated claim must stay unallocated in the cache")
		Expect(claimDeviceClasses(&cached.Spec)).To(Equal([]string{"gpu.nvidia.com"}))
	})
})

var _ = Describe("The transform of the nodes", func() {
	// ruleNode is the node of NVSentinel's TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads, without the
	// quarantine annotation, which the drainer does not read.
	ruleNode := func() *corev1.Node {
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "node-a",
				Labels: map[string]string{
					"scheduler":        "slurm",
					"example.com/pool": "inference",
					"large":            "metadata",
				},
				Annotations: map[string]string{"example.com/team": "alpha", "unrelated": "discard"},
			},
			Spec:   corev1.NodeSpec{Unschedulable: true},
			Status: corev1.NodeStatus{Phase: corev1.NodeRunning},
		}
	}

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransformRetainsEventAndEvaluatorFields
	// The quarantine annotation of NVSentinel has no counterpart: the drainer reads the quarantine from the Incident.
	It("keeps only the identity of the node when no Node rule reads it", func() {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "node-a",
				UID:             types.UID("node-uid"),
				ResourceVersion: "42",
				Labels:          map[string]string{"large": "metadata"},
				Annotations:     map[string]string{"unrelated": "discard"},
			},
			Spec:   corev1.NodeSpec{Unschedulable: true},
			Status: corev1.NodeStatus{Phase: corev1.NodeRunning},
		}

		cached := transformNode(node)
		Expect(cached.Name).To(Equal(node.Name))
		Expect(cached.UID).To(Equal(node.UID))
		Expect(cached.ResourceVersion).To(Equal(node.ResourceVersion))
		Expect(cached.Labels).To(BeEmpty())
		Expect(cached.Annotations).To(BeEmpty())
		Expect(cached.Spec).To(Equal(corev1.NodeSpec{}))
		Expect(cached.Status).To(Equal(corev1.NodeStatus{}))
	})

	DescribeTable("keeps only what the Node rules read",
		func(expressions []string, wantLabels, wantAnnotations map[string]string, wantUnschedulable bool) {
			node := ruleNode()

			cached := transformNode(node, expressions...)
			Expect(cached.Labels).To(Equal(wantLabels))
			Expect(cached.Annotations).To(Equal(wantAnnotations))
			Expect(cached.Spec.Unschedulable).To(Equal(wantUnschedulable))
			Expect(cached.Status).To(Equal(corev1.NodeStatus{}))
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/no rules
		Entry("no rules", nil, nil, nil, false),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/literal label keeps that label and the spec
		Entry("a literal label keeps that label and the spec",
			[]string{`"scheduler" in node.metadata.labels && node.metadata.labels["scheduler"] == "slurm"`},
			map[string]string{"scheduler": "slurm"}, map[string]string{}, true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/literal annotation keeps that annotation and the quarantine annotation
		Entry("a literal annotation keeps that annotation",
			[]string{`"example.com/team" in node.metadata.annotations`},
			map[string]string{}, map[string]string{"example.com/team": "alpha"}, true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/label prefix keeps every label
		Entry("a label prefix keeps every label",
			[]string{`node.metadata.labels.exists(k, k.startsWith("example.com/"))`},
			ruleNode().Labels, map[string]string{}, true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/size of the label map keeps every label
		Entry("the size of the label map keeps every label",
			[]string{`size(node.metadata.labels) > 0`}, ruleNode().Labels, map[string]string{}, true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/computed label key keeps every label
		Entry("a computed label key keeps every label",
			[]string{`node.metadata.labels[node.metadata.name] == "node-a"`}, ruleNode().Labels, map[string]string{},
			true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/status read drops status and keeps spec
		Entry("a read of the status drops the status and keeps the spec",
			[]string{`node.status.phase == "Running"`}, map[string]string{}, map[string]string{}, true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/unparseable expression keeps every label and annotation
		Entry("an expression that does not parse keeps every label and annotation",
			[]string{`node.metadata.labels[`}, ruleNode().Labels, ruleNode().Annotations, true),
	)

	DescribeTable("keeps the metadata that the Node rules read",
		func(expressions []string, wantGeneration int64, wantCreated bool, wantManagedFields bool) {
			created := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
			managedFields := []metav1.ManagedFieldsEntry{
				{Manager: "kubelet", Operation: metav1.ManagedFieldsOperationUpdate},
			}
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Name:              "node-a",
				UID:               types.UID("node-uid"),
				ResourceVersion:   "42",
				Generation:        3,
				CreationTimestamp: created,
				ManagedFields:     managedFields,
			}}

			cached := transformNode(node, expressions...)
			Expect(cached.Name).To(Equal(node.Name))
			Expect(cached.UID).To(Equal(node.UID))
			Expect(cached.ResourceVersion).To(Equal(node.ResourceVersion))
			Expect(cached.Generation).To(Equal(wantGeneration))

			if wantCreated {
				Expect(cached.CreationTimestamp).To(Equal(created))
			} else {
				Expect(cached.CreationTimestamp).To(Equal(metav1.Time{}))
			}

			if wantManagedFields {
				Expect(cached.ManagedFields).To(Equal(managedFields))
			} else {
				Expect(cached.ManagedFields).To(BeNil())
			}
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsMetadataTheRuleReads/no rules keeps only the identity
		Entry("no rules keeps only the identity", nil, int64(0), false, false),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsMetadataTheRuleReads/generation read keeps generation
		Entry("a read of the generation keeps the generation",
			[]string{`node.metadata.generation == 3`}, int64(3), true, false),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsMetadataTheRuleReads/label read still keeps the other metadata fields
		Entry("a read of a label still keeps the other metadata fields",
			[]string{`"scheduler" in node.metadata.labels`}, int64(3), true, false),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsMetadataTheRuleReads/managedFields read keeps managedFields
		Entry("a read of the managed fields keeps the managed fields",
			[]string{`size(node.metadata.managedFields) > 0`}, int64(3), true, true),
	)

	DescribeTable("gives a rule a cached node on which an absent key evaluates to false",
		func(expression string, want bool) {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Name:        "node-a",
				Labels:      map[string]string{"large": "metadata"},
				Annotations: map[string]string{"unrelated": "discard"},
			}}

			cached := transformNode(node, expression)

			rule, err := celrule.NewNodeRule(expression)
			Expect(err).NotTo(HaveOccurred())
			Expect(rule.Evaluate(cached)).To(Equal(want))
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent label
		Entry("an absent label", `"scheduler" in node.metadata.labels`, false),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent annotation
		Entry("an absent annotation", `"example.com/team" in node.metadata.annotations`, false),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent label negated
		Entry("an absent label, negated", `!("scheduler" in node.metadata.labels)`, true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/present label
		Entry("a present label", `"large" in node.metadata.labels`, true),
	)
})

var _ = Describe("The cache of the drainer", func() {
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestInformerTransformsIntegrateWithIndexes
	// The pod of a system namespace does not apply: the drainer has no system namespaces.
	It("indexes only the pods that a drain can move, with the fields that the transforms keep", func(ctx SpecContext) {
		namespace := createNamespace(ctx)
		nodeName := uniqueName("node")

		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: map[string]string{"large": "x"}}}
		Expect(env.Client.Create(ctx, node)).To(Succeed())
		DeferCleanup(func(ctx context.Context) { Expect(env.Client.Delete(ctx, node)).To(Succeed()) })

		daemon := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "daemon", Namespace: namespace, OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "daemon", UID: "daemon-uid"},
			}},
			Spec: corev1.PodSpec{NodeName: nodeName, Containers: []corev1.Container{{Name: "c", Image: "daemon:latest"}}},
		}
		eligible := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "eligible", Namespace: namespace},
			Spec:       corev1.PodSpec{NodeName: nodeName, Containers: []corev1.Container{{Name: "c", Image: "workload:latest"}}},
		}

		for _, pod := range []*corev1.Pod{daemon, eligible} {
			Expect(env.Client.Create(ctx, pod)).To(Succeed())
			DeferCleanup(forceDelete, pod.Namespace, pod.Name)
		}

		podCache, err := cache.New(env.Config, cache.Options{
			Scheme: env.Scheme,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Pod{}:  {Transform: PodTransform()},
				&corev1.Node{}: {Transform: NodeTransform(NodeFieldsWithRules(nil))},
			},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(SetupIndexes(ctx, podCache)).To(Succeed())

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

		cachedNode, err := NewInformers(podCache, env.Clientset, nil).GetNode(ctx, nodeName)
		Expect(err).NotTo(HaveOccurred())
		Expect(cachedNode.UID).To(Equal(node.UID))
		Expect(cachedNode.ResourceVersion).To(Equal(node.ResourceVersion))
		Expect(cachedNode.Labels).To(BeEmpty())
	})
})
