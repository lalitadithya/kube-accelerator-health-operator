package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
)

// newNodeClient returns a reconciler that reads the Nodes from nodeInformers, and patches them with the clientset.
func newNodeClient(nodeInformers client.Reader) *Reconciler {
	return &Reconciler{client: cachedClient(nodeInformers), nodes: env.Clientset.CoreV1().Nodes()}
}

// cachedNodeOf returns the Node name that r reads from its cache.
func cachedNodeOf(ctx context.Context, r *Reconciler, name string) (*corev1.Node, error) {
	node := &corev1.Node{}

	return node, r.client.Get(ctx, client.ObjectKey{Name: name}, node)
}

// applyQuarantine adds the parts of plan that the cached Node lacks, with one patch of the stage.
func applyQuarantine(ctx context.Context, r *Reconciler, name string, plan *v1alpha1.QuarantinePlan) error {
	syncInformers(ctx)

	node, err := cachedNodeOf(ctx, r, name)
	if err != nil {
		return err
	}

	desired := node.DeepCopy()
	nodequarantine.Apply(ctx, desired, plan)

	return r.patchNode(ctx, node, desired)
}

// liftQuarantine removes the parts of plan that the cached Node has, with one patch of the stage, as the release does.
func liftQuarantine(ctx context.Context, r *Reconciler, name string, plan *v1alpha1.QuarantinePlan) error {
	syncInformers(ctx)

	node, err := cachedNodeOf(ctx, r, name)
	if err != nil {
		return err
	}

	desired := node.DeepCopy()
	nodequarantine.Lift(desired, plan)

	return r.patchNode(ctx, node, desired)
}

var _ = Describe("The Node patches of the stage", func() {
	testTaint := corev1.Taint{Key: "test-key", Value: "test-value", Effect: corev1.TaintEffectNoSchedule}
	testPlanTaints := []v1alpha1.QuarantineTaint{{Key: testTaint.Key, Value: testTaint.Value, Effect: testTaint.Effect}}
	quarantine := v1alpha1.QuarantineOperationQuarantine

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestQuarantineNodeAndSetAnnotations
	It("applies the taint, the cordon and the label of a plan to a Node", func(ctx context.Context) {
		name := uniqueName("apply")
		createNode(ctx, name)

		Expect(applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantinePlan{Operation: quarantine,
			Cordon: &v1alpha1.Cordon{}, Taints: testPlanTaints,
			Labels: []v1alpha1.QuarantineLabel{{Key: "example.com/cordon-reason", Value: "gpu-error"}}})).To(Succeed())

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(testTaint))
		Expect(node.Labels).To(HaveKeyWithValue("example.com/cordon-reason", "gpu-error"))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnQuarantineNodeAndRemoveAnnotations
	It("removes the taint, the cordon and the label of a plan at the release", func(ctx context.Context) {
		name := uniqueName("lift")
		createNode(ctx, name, cordoned, withTaints(testTaint),
			withLabels(map[string]string{"example.com/cordon-reason": "gpu-error"}))

		Expect(liftQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantinePlan{Operation: quarantine,
			Cordon: &v1alpha1.Cordon{}, Taints: testPlanTaints,
			Labels: []v1alpha1.QuarantineLabel{{Key: "example.com/cordon-reason", Value: "gpu-error"}}})).To(Succeed())

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		Expect(node.Labels).NotTo(HaveKey("example.com/cordon-reason"))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_NodeNotFound
	It("fails to quarantine a Node that does not exist", func(ctx context.Context) {
		err := applyQuarantine(ctx, newNodeClient(informers), uniqueName("missing"),
			&v1alpha1.QuarantinePlan{Operation: quarantine, Cordon: &v1alpha1.Cordon{}})

		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "error: %v", err)
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_NoChanges
	It("writes nothing for a plan that applies nothing", func(ctx context.Context) {
		name := uniqueName("nothing")
		node := createNode(ctx, name)

		Expect(applyQuarantine(ctx, newNodeClient(informers), name,
			&v1alpha1.QuarantinePlan{Operation: quarantine})).To(Succeed())

		Expect(getNode(ctx, name).ResourceVersion).To(Equal(node.ResourceVersion))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_NoChanges
	It("lifts the cordon of a plan from a Node that is not cordoned", func(ctx context.Context) {
		name := uniqueName("lift-clean")
		node := createNode(ctx, name)

		Expect(liftQuarantine(ctx, newNodeClient(informers), name,
			&v1alpha1.QuarantinePlan{Operation: quarantine, Cordon: &v1alpha1.Cordon{}})).To(Succeed())

		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		Expect(getNode(ctx, name).ResourceVersion).To(Equal(node.ResourceVersion))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_PartialTaintRemoval
	It("removes only the taint of the plan", func(ctx context.Context) {
		name := uniqueName("lift-taint")
		taint1 := corev1.Taint{Key: "taint1", Value: "val1", Effect: corev1.TaintEffectNoSchedule}
		taint2 := corev1.Taint{Key: "taint2", Value: "val2", Effect: corev1.TaintEffectPreferNoSchedule}
		createNode(ctx, name, cordoned, withTaints(taint1, taint2))

		Expect(liftQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantinePlan{Operation: quarantine,
			Taints: []v1alpha1.QuarantineTaint{{Key: "taint1", Value: "val1", Effect: corev1.TaintEffectNoSchedule}},
		})).To(Succeed())

		node := getNode(ctx, name)
		Expect(taintsOf(node)).To(ConsistOf(taint2))
		Expect(node.Spec.Unschedulable).To(BeTrue())
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_PartialAnnotationRemoval
	It("removes only the label of the plan", func(ctx context.Context) {
		name := uniqueName("lift-label")
		createNode(ctx, name, cordoned, withLabels(map[string]string{"label1": "value1", "label2": "value2"}))

		Expect(liftQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantinePlan{Operation: quarantine,
			Cordon: &v1alpha1.Cordon{}, Labels: []v1alpha1.QuarantineLabel{{Key: "label1", Value: "value1"}},
		})).To(Succeed())

		node := getNode(ctx, name)
		Expect(node.Labels).NotTo(HaveKey("label1"))
		Expect(node.Labels).To(HaveKeyWithValue("label2", "value2"))
		Expect(node.Spec.Unschedulable).To(BeFalse())
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_AlreadyTaintedCordoned
	It("does not duplicate a taint or a cordon that the Node already has", func(ctx context.Context) {
		name := uniqueName("already")
		node := createNode(ctx, name, cordoned, withTaints(testTaint))

		Expect(applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantinePlan{Operation: quarantine,
			Cordon: &v1alpha1.Cordon{}, Taints: testPlanTaints})).To(Succeed())

		current := getNode(ctx, name)
		Expect(taintsOf(current)).To(ConsistOf(testTaint))
		Expect(current.Spec.Unschedulable).To(BeTrue())
		Expect(current.ResourceVersion).To(Equal(node.ResourceVersion))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_InvalidTaintEffect
	It("fails for a taint whose effect the API server rejects", func(ctx context.Context) {
		name := uniqueName("bad-effect")
		createNode(ctx, name)

		err := applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantinePlan{Operation: quarantine,
			Taints: []v1alpha1.QuarantineTaint{{Key: "weird-key", Value: "weird-value", Effect: "SomeInvalidEffect"}}})

		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "error: %v", err)
		Expect(getNode(ctx, name).Spec.Taints).To(BeEmpty())
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_OverwriteAnnotation
	It("overwrites the value of a label that has the key of the label of the plan", func(ctx context.Context) {
		name := uniqueName("overwrite")
		createNode(ctx, name, withLabels(map[string]string{"existing-key": "old-value"}))

		Expect(applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantinePlan{Operation: quarantine,
			Labels: []v1alpha1.QuarantineLabel{{Key: "existing-key", Value: "new-value"}}})).To(Succeed())

		Expect(getNode(ctx, name).Labels).To(HaveKeyWithValue("existing-key", "new-value"))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_NonExistentTaintRemoval
	It("lifts the cordon and the label when the taint of the plan is gone from the Node", func(ctx context.Context) {
		name := uniqueName("lift-gone-taint")
		taint1 := corev1.Taint{Key: "taint1", Value: "val1", Effect: corev1.TaintEffectNoSchedule}
		createNode(ctx, name, cordoned, withTaints(taint1), withLabels(map[string]string{"recovery-marker": "present"}))

		Expect(liftQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantinePlan{Operation: quarantine,
			Cordon: &v1alpha1.Cordon{}, Labels: []v1alpha1.QuarantineLabel{{Key: "recovery-marker", Value: "present"}},
			Taints: []v1alpha1.QuarantineTaint{{Key: "taint-nonexistent", Value: "x",
				Effect: corev1.TaintEffectNoSchedule}}})).To(Succeed())

		node := getNode(ctx, name)
		Expect(taintsOf(node)).To(ConsistOf(taint1))
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Labels).NotTo(HaveKey("recovery-marker"))
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_EmptyTaintKeyOrValue
	It("fails for a taint with no key", func(ctx context.Context) {
		name := uniqueName("empty-taint")
		createNode(ctx, name)

		err := applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantinePlan{Operation: quarantine,
			Taints: []v1alpha1.QuarantineTaint{{Effect: corev1.TaintEffectNoSchedule}}})

		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "error: %v", err)
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_EmptyAnnotationKey
	It("fails for a label with no key", func(ctx context.Context) {
		name := uniqueName("empty-label")
		createNode(ctx, name)

		err := applyQuarantine(ctx, newNodeClient(informers), name, &v1alpha1.QuarantinePlan{Operation: quarantine,
			Labels: []v1alpha1.QuarantineLabel{{Value: "empty-key-value"}}})

		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "error: %v", err)
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUpdateNode_CachedNode_UsesPatchAndSkipsNoOp
	It("writes a change once, and nothing when the Node already has it", func(ctx context.Context) {
		name := uniqueName("no-op")
		node := createNode(ctx, name)
		c := newNodeClient(informers)
		count := countUpdates(ctx, node)
		plan := &v1alpha1.QuarantinePlan{Operation: quarantine, Cordon: &v1alpha1.Cordon{}}

		Expect(applyQuarantine(ctx, c, name, plan)).To(Succeed())
		Expect(applyQuarantine(ctx, c, name, plan)).To(Succeed())

		Expect(count()).To(Equal(1))
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
	})

	Describe("the transform of the Node informer", func() {
		// NVSentinel: fault-quarantine/pkg/informer/node_informer_cache_test.go: TestNodeCacheTransform_RetainAll_StripsOnlyStatus
		It("drops the status and the managed fields of a Node, and keeps the rest for a rule that reads all of metadata",
			func() {
				keys := nodecache.NewPruningKeys()
				keys.AddNodeExpression("size(node.metadata) > 0")
				node := fullNode()
				want := node.DeepCopy()
				want.Status = corev1.NodeStatus{}
				want.ManagedFields = nil

				transformed, err := nodeTransform(keys)(node)

				Expect(err).NotTo(HaveOccurred())
				Expect(transformed).To(Equal(want))
			})

		It("keeps the identity, the spec, the labels and the annotations that the stage reads, and not a label that "+
			"only its field manager owns", func() {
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
			want.Labels = map[string]string{faultLabelKey: "critical", "zone": "a"}
			want.Annotations = map[string]string{"pool": "training"}
			want.ManagedFields = nil
			want.Status = corev1.NodeStatus{}

			transformed, err := nodeTransform(keys)(node)

			Expect(err).NotTo(HaveOccurred())
			Expect(transformed).To(Equal(want), "a Node rule keeps the other metadata, such as the owner references")
		})

		It("keeps only the identity and the spec of a Node with no Node rule", func() {
			keys := nodecache.NewPruningKeys()
			keys.AddLabel(faultLabelKey)

			transformed, err := nodeTransform(keys)(fullNode())

			Expect(err).NotTo(HaveOccurred())
			Expect(transformed).To(Equal(&corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "full-node", UID: "full-node-uid"},
				Spec:       fullNode().Spec,
			}))
		})

		// NVSentinel: fault-quarantine/pkg/nodecache/nodecache_test.go: TestTransform_NilMaps_StayNil
		It("keeps the missing labels and annotations of a Node missing", func() {
			transformed, err := nodeTransform(nodecache.NewPruningKeys())(
				&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "no-maps"}})

			Expect(err).NotTo(HaveOccurred())
			Expect(transformed.(*corev1.Node).Labels).To(BeNil())
			Expect(transformed.(*corev1.Node).Annotations).To(BeNil())
		})

		// NVSentinel: fault-quarantine/pkg/nodecache/nodecache_test.go: TestTransform_NonNodeObject_ReturnsError
		It("rejects an object that is not a Node", func() {
			_, err := nodeTransform(nodecache.NewPruningKeys())(&corev1.Pod{})

			Expect(err).To(HaveOccurred())
		})
	})
})

// nodeTransform returns the Node transform of the cache for keys, the Node keys of the quarantine.
func nodeTransform(keys nodecache.Keys) toolscache.TransformFunc {
	options := healthcache.OptionsFor(keys, nil)

	for obj, byObject := range options.ByObject {
		if _, ok := obj.(*corev1.Node); ok {
			return byObject.Transform
		}
	}

	return nil
}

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
