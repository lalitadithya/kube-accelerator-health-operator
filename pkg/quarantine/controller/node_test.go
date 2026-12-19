package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
)

// The specs of nodeClient. It writes a quarantine to its Node with nodequarantine.Apply and unquarantineNode, and reads
// the Nodes from the informers. A spec of a quarantine annotation of NVSentinel is a spec of a quarantine label here.

// newNodeClient returns the Node client of the stage, which reads the Nodes from nodeInformers. The informers and the
// client keep the label keys of nodeClientKeys, as the cache of the stage keeps the label keys of its rules.
func newNodeClient(nodeInformers client.Reader) *nodeClient {
	return &nodeClient{nodes: env.Clientset.CoreV1().Nodes(), cache: nodeInformers, keys: nodeClientKeys()}
}

// frozenNodeClientInformers returns informers of the Nodes that lag, as frozenInformers does, with the keys of
// nodeClientKeys.
func frozenNodeClientInformers(ctx context.Context) cache.Cache {
	GinkgoHelper()

	return frozenCache(ctx, CacheOptions(nodeClientKeys()))
}

// applyQuarantine applies the quarantine q to the Node with the Node client of the stage.
func applyQuarantine(ctx context.Context, c *nodeClient, name string, q *v1alpha1.QuarantineStatus) error {
	syncInformers(ctx)

	return c.UpdateNode(ctx, name, nil, func(node *corev1.Node) error {
		return nodequarantine.Apply(ctx, node, q)
	})
}

// liftQuarantine removes the quarantine q from the Node with the Node client of the stage, as the release does.
func liftQuarantine(ctx context.Context, c *nodeClient, name string, q *v1alpha1.QuarantineStatus) error {
	syncInformers(ctx)

	return c.UpdateNode(ctx, name, recordedLabels(q), func(node *corev1.Node) error {
		return unquarantineNode(ctx, node, q)
	})
}

var _ = Describe("The Node client of the stage", func() {
	testTaint := corev1.Taint{Key: "test-key", Value: "test-value", Effect: corev1.TaintEffectNoSchedule}
	testAppliedTaint := v1alpha1.AppliedTaint{Key: "test-key", Value: "test-value", Effect: corev1.TaintEffectNoSchedule}

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestQuarantineNodeAndSetAnnotations
	It("applies the taints, the cordon and the labels of a quarantine to a Node", func(ctx context.Context) {
		name := uniqueName("apply")
		createNode(ctx, name)

		Expect(applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{
			Cordoned: true,
			Taints:   []v1alpha1.AppliedTaint{testAppliedTaint},
			Labels:   []v1alpha1.AppliedLabel{{Key: "example.com/cordon-reason", Value: "gpu-error"}},
		})).To(Succeed())

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(testTaint))
		Expect(node.Labels).To(HaveKeyWithValue("example.com/cordon-reason", "gpu-error"))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestQuarantineNodeAndSetAnnotationsMergesAppliedLabelWinners
	It("keeps the label value of the higher priority when a later quarantine merges its labels", func(ctx context.Context) {
		name := uniqueName("label-winners")
		createNode(ctx, name)
		c := newNodeClient(informers)
		first := []v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "critical", Priority: 10}}
		Expect(applyQuarantine(ctx, c, name, &v1alpha1.QuarantineStatus{Labels: first})).To(Succeed())

		merged := mergeAppliedLabels(first, []v1alpha1.AppliedLabel{
			{Key: faultLabelKey, Value: "degraded", Priority: 5, Order: 1},
			{Key: "nvidia.com/network-fault", Value: "active", Priority: 5, Order: 1},
		})
		Expect(applyQuarantine(ctx, c, name, &v1alpha1.QuarantineStatus{Labels: merged})).To(Succeed())

		Expect(merged).To(Equal([]v1alpha1.AppliedLabel{
			{Key: faultLabelKey, Value: "critical", Priority: 10},
			{Key: "nvidia.com/network-fault", Value: "active", Priority: 5, Order: 1},
		}))
		node := getNode(ctx, name)
		Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "critical"))
		Expect(node.Labels).To(HaveKeyWithValue("nvidia.com/network-fault", "active"))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnQuarantineNodeAndRemoveAnnotations
	It("removes the taints, the cordon and the labels of a quarantine at the release", func(ctx context.Context) {
		name := uniqueName("lift")
		createNode(ctx, name, cordoned, withTaints(testTaint),
			withLabels(map[string]string{"example.com/cordon-reason": "gpu-error"}))

		Expect(liftQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{
			Cordoned: true,
			Taints:   []v1alpha1.AppliedTaint{testAppliedTaint},
			Labels:   []v1alpha1.AppliedLabel{{Key: "example.com/cordon-reason", Value: "gpu-error"}},
		})).To(Succeed())

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		Expect(node.Labels).NotTo(HaveKey("example.com/cordon-reason"))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_NodeNotFound
	It("fails to quarantine a Node that does not exist", func(ctx context.Context) {
		err := applyQuarantine(ctx, newNodeClient(informers), uniqueName("missing"),
			&v1alpha1.QuarantineStatus{Cordoned: true})

		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "error: %v", err)
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_NoChanges
	It("writes nothing for a quarantine that applies nothing", func(ctx context.Context) {
		name := uniqueName("nothing")
		node := createNode(ctx, name)

		Expect(applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{})).To(Succeed())

		Expect(getNode(ctx, name).ResourceVersion).To(Equal(node.ResourceVersion))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_NoChanges
	It("lifts the cordon of a quarantine from a Node that is not cordoned", func(ctx context.Context) {
		name := uniqueName("lift-clean")
		createNode(ctx, name)

		Expect(liftQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{Cordoned: true})).
			To(Succeed())

		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_PartialTaintRemoval
	It("removes only the taints of the quarantine", func(ctx context.Context) {
		name := uniqueName("lift-taint")
		taint1 := corev1.Taint{Key: "taint1", Value: "val1", Effect: corev1.TaintEffectNoSchedule}
		taint2 := corev1.Taint{Key: "taint2", Value: "val2", Effect: corev1.TaintEffectPreferNoSchedule}
		createNode(ctx, name, cordoned, withTaints(taint1, taint2))

		Expect(liftQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{
			Taints: []v1alpha1.AppliedTaint{{Key: "taint1", Value: "val1", Effect: corev1.TaintEffectNoSchedule}},
		})).To(Succeed())

		node := getNode(ctx, name)
		Expect(taintsOf(node)).To(ConsistOf(taint2))
		Expect(node.Spec.Unschedulable).To(BeTrue())
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_PartialAnnotationRemoval
	It("removes only the labels of the quarantine", func(ctx context.Context) {
		name := uniqueName("lift-label")
		createNode(ctx, name, cordoned, withLabels(map[string]string{"label1": "value1", "label2": "value2"}))

		Expect(liftQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{
			Cordoned: true,
			Labels:   []v1alpha1.AppliedLabel{{Key: "label1", Value: "value1"}},
		})).To(Succeed())

		node := getNode(ctx, name)
		Expect(node.Labels).NotTo(HaveKey("label1"))
		Expect(node.Labels).To(HaveKeyWithValue("label2", "value2"))
		Expect(node.Spec.Unschedulable).To(BeFalse())
	})

	// The label of a record that is neither a label of the policies nor a label of the field manager of the stage: see
	// withRecordedLabels.
	It("reads a label of a record that the cache does not keep from the API server, and removes it at the release",
		func(ctx context.Context) {
			name := uniqueName("record-label")
			createNode(ctx, name, withLabels(map[string]string{"example.com/earlier-policy": "active"}))
			syncInformers(ctx)
			requests := &nodeRequests{}
			c := &nodeClient{nodes: countingNodes(name, requests), cache: informers, keys: nodeClientKeys()}
			q := &v1alpha1.QuarantineStatus{Labels: []v1alpha1.AppliedLabel{
				{Key: "example.com/earlier-policy", Value: "active"}}}

			cached, err := c.cachedNode(ctx, name)
			Expect(err).NotTo(HaveOccurred())
			Expect(cached.Labels).NotTo(HaveKey("example.com/earlier-policy"))

			node, err := c.withRecordedLabels(ctx, cached, recordedLabels(q))
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Labels).To(HaveKeyWithValue("example.com/earlier-policy", "active"))
			Expect(missingParts(node, q)).To(BeEmpty())

			_, err = c.withRecordedLabels(ctx, node, recordedLabels(q))
			Expect(err).NotTo(HaveOccurred())
			Expect(requests.reads.Load()).To(BeEquivalentTo(1), "a Node with the labels of the record needs no read")

			Expect(liftQuarantine(ctx, c, name, q)).To(Succeed())
			Expect(getNode(ctx, name).Labels).NotTo(HaveKey("example.com/earlier-policy"))
		})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_AlreadyTaintedCordoned
	It("does not duplicate a taint or a cordon that the Node already has", func(ctx context.Context) {
		name := uniqueName("already")
		node := createNode(ctx, name, cordoned, withTaints(testTaint))

		Expect(applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{
			Cordoned: true,
			Taints:   []v1alpha1.AppliedTaint{testAppliedTaint},
		})).To(Succeed())

		current := getNode(ctx, name)
		Expect(taintsOf(current)).To(ConsistOf(testTaint))
		Expect(current.Spec.Unschedulable).To(BeTrue())
		Expect(current.ResourceVersion).To(Equal(node.ResourceVersion))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_InvalidTaintEffect
	It("fails for a taint whose effect the API server rejects", func(ctx context.Context) {
		name := uniqueName("bad-effect")
		createNode(ctx, name)

		err := applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{
			Taints: []v1alpha1.AppliedTaint{{Key: "weird-key", Value: "weird-value", Effect: "SomeInvalidEffect"}},
		})

		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "error: %v", err)
		Expect(getNode(ctx, name).Spec.Taints).To(BeEmpty())
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_OverwriteAnnotation
	It("overwrites the value of a label that has the key of a label of the quarantine", func(ctx context.Context) {
		name := uniqueName("overwrite")
		createNode(ctx, name, withLabels(map[string]string{"existing-key": "old-value"}))

		Expect(applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{
			Labels: []v1alpha1.AppliedLabel{{Key: "existing-key", Value: "new-value"}},
		})).To(Succeed())

		Expect(getNode(ctx, name).Labels).To(HaveKeyWithValue("existing-key", "new-value"))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_NonExistentTaintRemoval
	It("lifts the cordon and the labels when a taint of the quarantine is gone from the Node", func(ctx context.Context) {
		name := uniqueName("lift-gone-taint")
		taint1 := corev1.Taint{Key: "taint1", Value: "val1", Effect: corev1.TaintEffectNoSchedule}
		createNode(ctx, name, cordoned, withTaints(taint1), withLabels(map[string]string{"recovery-marker": "present"}))

		Expect(liftQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{
			Cordoned: true,
			Taints:   []v1alpha1.AppliedTaint{{Key: "taint-nonexistent", Value: "x", Effect: corev1.TaintEffectNoSchedule}},
			Labels:   []v1alpha1.AppliedLabel{{Key: "recovery-marker", Value: "present"}},
		})).To(Succeed())

		node := getNode(ctx, name)
		Expect(taintsOf(node)).To(ConsistOf(taint1))
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Labels).NotTo(HaveKey("recovery-marker"))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_EmptyTaintKeyOrValue
	It("fails for a taint with no key", func(ctx context.Context) {
		name := uniqueName("empty-taint")
		createNode(ctx, name)

		err := applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{
			Taints: []v1alpha1.AppliedTaint{{Effect: corev1.TaintEffectNoSchedule}},
		})

		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "error: %v", err)
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_EmptyAnnotationKey
	It("fails for a label with no key", func(ctx context.Context) {
		name := uniqueName("empty-label")
		createNode(ctx, name)

		err := applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantineStatus{
			Labels: []v1alpha1.AppliedLabel{{Value: "empty-key-value"}},
		})

		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "error: %v", err)
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUpdateNode_CachedNode_UsesPatchAndSkipsNoOp
	It("writes a change once, and nothing when the Node already has it", func(ctx context.Context) {
		name := uniqueName("no-op")
		node := createNode(ctx, name)
		c := newNodeClient(informers)
		count := countUpdates(ctx, node)

		Expect(applyQuarantine(ctx, c, name, &v1alpha1.QuarantineStatus{Cordoned: true})).To(Succeed())
		Expect(applyQuarantine(ctx, c, name, &v1alpha1.QuarantineStatus{Cordoned: true})).To(Succeed())

		Expect(count()).To(Equal(1))
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUpdateNode_ConcurrentTaintUpdate_RetriesFromLiveNode
	It("changes the Node again from the API server when another writer changed it after the cache read",
		func(ctx context.Context) {
			name := uniqueName("conflict")
			createNode(ctx, name)
			lagging := frozenNodeClientInformers(ctx)
			otherTaint := corev1.Taint{Key: "other-controller", Value: "updated", Effect: corev1.TaintEffectNoExecute}
			updateNode(ctx, name, withTaints(otherTaint))

			calls := 0
			ownTaint := corev1.Taint{Key: "fq", Value: "quarantined", Effect: corev1.TaintEffectNoSchedule}
			c := newNodeClient(lagging)
			addOwnTaint := func(node *corev1.Node) error {
				calls++
				node.Spec.Taints = append(node.Spec.Taints, ownTaint)

				return nil
			}

			// The format: the conflict fails the update, and the next update starts from the live Node.
			Expect(apierrors.IsConflict(c.UpdateNode(ctx, name, nil, addOwnTaint))).To(BeTrue())
			Expect(c.UpdateNode(ctx, name, nil, addOwnTaint)).To(Succeed())

			Expect(calls).To(Equal(2))
			Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(otherTaint, ownTaint))
		})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestGetNode_OwnWriteNotInCache_ReadsLiveNode
	It("reads the Node from the API server after its own write, while the cache does not have the write",
		func(ctx context.Context) {
			// NVSentinel also checks that the client reads the cache again after the cache gets the write. A stopped
			// informer never gets the write, so the spec checks only the live reads.
			name := uniqueName("own-write")
			createNode(ctx, name, cordoned, withLabels(map[string]string{"example.com/quarantined": "true"}))
			setNodeReady(ctx, name)
			c := newNodeClient(frozenNodeClientInformers(ctx))

			cached, err := c.GetNode(ctx, name)
			Expect(err).NotTo(HaveOccurred())
			Expect(cached.Spec.Unschedulable).To(BeTrue())
			Expect(cached.Status).To(Equal(corev1.NodeStatus{}))

			Expect(liftQuarantine(ctx, c, name, &v1alpha1.QuarantineStatus{
				Cordoned: true,
				Labels:   []v1alpha1.AppliedLabel{{Key: "example.com/quarantined", Value: "true"}},
			})).To(Succeed())

			live, err := c.GetNode(ctx, name)
			Expect(err).NotTo(HaveOccurred())
			Expect(live.Spec.Unschedulable).To(BeFalse())
			Expect(live.Labels).NotTo(HaveKey("example.com/quarantined"))
			Expect(live.Status).To(Equal(corev1.NodeStatus{}), "the live read strips the status, as the informer does")

			setNodeReady(ctx, name)
			live, err = c.GetNode(ctx, name)
			Expect(err).NotTo(HaveOccurred())
			Expect(live.ResourceVersion).To(Equal(getNode(ctx, name).ResourceVersion))
		})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestGetNode_ConcurrentUpdateCannotAcknowledgeAfterStaleSnapshot
	// BLOCKED: the spec must pause GetNode between its read of the informers and its read of the API server. The rules
	// of the tests forbid a hand-written client.Reader that pauses there, and nodeClient has no other seam. Needed: a
	// test hook in GetNode, or a callback that the spec can block.
	PIt("makes an update and a read of the same Node wait while a read holds a snapshot of the cache")

	Describe("the transform of the Node informer", func() {
		// NVSentinel: fault-quarantine/pkg/informer/node_informer_cache_test.go: TestNodeCacheTransform_RetainAll_StripsOnlyStatus
		It("drops the status and the managed fields of a Node, and keeps the rest for a rule that reads all of metadata",
			func() {
				// The rules of the PipelinePolicies cannot read the managed fields, so the transform always drops
				// them, as nodecache.StripForRules does.
				keys := nodecache.NewPruningKeys()
				keys.AddNodeExpression("size(node.metadata) > 0")
				node := fullNode()
				want := node.DeepCopy()
				want.Status = corev1.NodeStatus{}
				want.ManagedFields = nil

				transformed, err := NodeTransform(keys)(node)

				Expect(err).NotTo(HaveOccurred())
				Expect(transformed).To(Equal(want))
			})

		It("keeps the identity, the spec, the labels and the annotations that the stage reads, and the labels that "+
			"its field manager owns", func() {
			keys := nodecache.NewPruningKeys()
			keys.AddLabel(faultLabelKey)
			keys.AddNodeExpression(`'pool' in node.metadata.annotations && node.metadata.labels["zone"] == "a"`)

			node := fullNode()
			node.Labels = map[string]string{faultLabelKey: "critical", "zone": "a", "earlier-policy": "set",
				"other": "value"}
			node.Annotations = map[string]string{"pool": "training", "other": "value"}
			node.ManagedFields = append(node.ManagedFields, metav1.ManagedFieldsEntry{Manager: Name,
				Operation: metav1.ManagedFieldsOperationUpdate, FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(
					`{"f:metadata":{"f:labels":{"f:earlier-policy":{}}},"f:spec":{"f:unschedulable":{}}}`)})

			want := node.DeepCopy()
			want.Labels = map[string]string{faultLabelKey: "critical", "zone": "a", "earlier-policy": "set"}
			want.Annotations = map[string]string{"pool": "training"}
			want.ManagedFields = nil
			want.Status = corev1.NodeStatus{}

			transformed, err := NodeTransform(keys)(node)

			Expect(err).NotTo(HaveOccurred())
			Expect(transformed).To(Equal(want), "a Node rule keeps the other metadata, such as the owner references")
		})

		It("keeps only the identity and the spec of a Node with no Node rule", func() {
			keys := nodecache.NewPruningKeys()
			keys.AddLabel(faultLabelKey)

			transformed, err := NodeTransform(keys)(fullNode())

			Expect(err).NotTo(HaveOccurred())
			Expect(transformed).To(Equal(&corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "full-node", UID: "full-node-uid"},
				Spec:       fullNode().Spec,
			}))
		})

		// NVSentinel: fault-quarantine/pkg/nodecache/nodecache_test.go: TestTransform_NilMaps_StayNil
		It("keeps the missing labels and annotations of a Node missing", func() {
			transformed, err := NodeTransform(nodecache.NewPruningKeys())(
				&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "no-maps"}})

			Expect(err).NotTo(HaveOccurred())
			Expect(transformed.(*corev1.Node).Labels).To(BeNil())
			Expect(transformed.(*corev1.Node).Annotations).To(BeNil())
		})

		// NVSentinel: fault-quarantine/pkg/nodecache/nodecache_test.go: TestTransform_NonNodeObject_ReturnsError
		It("rejects an object that is not a Node", func() {
			_, err := NodeTransform(nodecache.NewPruningKeys())(&corev1.Pod{})

			Expect(err).To(HaveOccurred())
		})
	})
})

// fullNode returns a Node with metadata, a spec and a status.
func fullNode() *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "full-node",
			UID:             "full-node-uid",
			Labels:          map[string]string{"label": "value", "nvidia.com/gpu.present": "true"},
			Annotations:     map[string]string{"annotation": "value"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Machine", Name: "machine", UID: "m"}},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kubelet", Operation: metav1.ManagedFieldsOperationUpdate}},
		},
		Spec: corev1.NodeSpec{
			PodCIDR:       "10.0.0.0/24",
			Unschedulable: true,
			Taints:        []corev1.Taint{{Key: "taint", Value: "value", Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{
			Capacity:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
}

// setNodeReady sets the condition Ready of the Node, as its kubelet does.
func setNodeReady(ctx context.Context, name string) {
	GinkgoHelper()

	node := getNode(ctx, name)
	node.Status.Conditions = []corev1.NodeCondition{{
		Type: corev1.NodeReady, Status: corev1.ConditionTrue, LastHeartbeatTime: metav1.Now(),
	}}
	Expect(env.Client.Status().Update(ctx, node)).To(Succeed())
}
