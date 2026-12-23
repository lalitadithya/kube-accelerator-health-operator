package newnode

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The newnode reconciler", func() {
	Context("with a batch period", func() {
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler batching new nodes batches one node into a ValidationRequest
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler batching new nodes batches multiple nodes into a ValidationRequest
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler batching new nodes creates two ValidationRequests for two batches
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler batching new nodes does not add ineligible nodes to a pending batch
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler grouping by label batches all label values together when groupByLabel is unset
		It("creates one ValidationRequest for the new nodes of each period, owned by them, and marks each node",
			func(ctx SpecContext) {
				spec := specName()
				createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
				startReconciler(ctx, period, interceptor.Funcs{})

				first := createNode(ctx, spec, "first", map[string]string{rackLabel: "rack-a"})
				second := createNode(ctx, spec, "second", map[string]string{rackLabel: "rack-b"})

				old := newNode(spec, "old", nil)
				old.Spec.Taints = nil
				Expect(env.Client.Create(ctx, old)).To(Succeed())

				validated := newNode(spec, "validated", nil)
				validated.Status.Conditions = []corev1.NodeCondition{{Type: v1alpha1.NodeConditionNewNodeValidated,
					Status: corev1.ConditionTrue, Reason: "PreExisting"}}
				Expect(env.Client.Create(ctx, validated)).To(Succeed())

				request := expectRequest(ctx, first, second)
				Expect(request.Name).To(HavePrefix(requestPrefix))
				Expect(request.Annotations).To(HaveKeyWithValue(v1alpha1.NewNodeRuleAnnotation, spec+"/new-nodes"))
				Expect(request.Spec.Trigger).To(Equal(v1alpha1.ValidationTriggerNewNode))
				Expect(request.Spec.Tests).To(Equal([]string{dcgmTest}))
				Expect(request.OwnerReferences).To(ConsistOf(ownerOf(first), ownerOf(second)))

				expectCondition(ctx, first, request)
				expectCondition(ctx, second, request)

				third := createNode(ctx, spec, "third", nil)
				Expect(expectRequest(ctx, third).Name).NotTo(Equal(request.Name))

				expectNoRequest(ctx, old, validated)
				Expect(conditionOf(ctx, Default, old.Name)).To(BeNil())
				Expect(conditionOf(ctx, Default, validated.Name)).To(HaveField("Reason", "PreExisting"))
			})

		It("ends a batch at 100 nodes, and starts the next batch with the next node", func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
			startReconciler(ctx, time.Hour, interceptor.Funcs{})

			var nodes []*corev1.Node
			for range maxBatchNodes + 1 {
				nodes = append(nodes, createNode(ctx, spec, utilrand.String(8), nil))
			}

			var request *v1alpha1.ValidationRequest

			Eventually(ctx, func(g Gomega) {
				list := &v1alpha1.ValidationRequestList{}
				g.Expect(env.Client.List(ctx, list)).To(Succeed())
				g.Expect(list.Items).To(HaveLen(1))
				g.Expect(list.Items[0].Spec.Targets).To(HaveLen(maxBatchNodes))

				request = &list.Items[0]
			}).WithTimeout(timeout).Should(Succeed())

			var waiting []*corev1.Node

			for _, node := range nodes {
				if !slices.Contains(request.TargetNodeNames(), node.Name) {
					waiting = append(waiting, node)
				}
			}

			Expect(waiting).To(HaveLen(1))
			expectNoRequest(ctx, waiting...)
		})
	})

	It("with no batch period, creates a ValidationRequest for each new node at once", func(ctx SpecContext) {
		spec := specName()
		createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
		startReconciler(ctx, 0, interceptor.Funcs{})

		first := createNode(ctx, spec, "first", nil)
		second := createNode(ctx, spec, "second", nil)

		expectCondition(ctx, first, expectRequest(ctx, first))
		expectCondition(ctx, second, expectRequest(ctx, second))
	})

	Context("with groupBy", func() {
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler grouping by label creates one ValidationRequest per label value
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler grouping by label never batches a node without the label with a labeled node
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler grouping by label flushes each group at the end of its own batch period
		It("creates one ValidationRequest for each rule and each label value, and one for the nodes without the label",
			func(ctx SpecContext) {
				spec := specName()
				racks := newNodeRule(spec, "racks", dcgmTest)
				racks.GroupBy = rackLabel
				gold := newNodeRule(spec, "gold", ncclTest, "'example.com/tier' in node.metadata.labels")
				gold.Priority = 10
				createPolicy(ctx, spec, racks, gold)
				startReconciler(ctx, period, interceptor.Funcs{})

				a1 := createNode(ctx, spec, "a1", map[string]string{rackLabel: "rack-a"})
				a2 := createNode(ctx, spec, "a2", map[string]string{rackLabel: "rack-a"})
				b1 := createNode(ctx, spec, "b1", map[string]string{rackLabel: "rack-b"})
				empty := createNode(ctx, spec, "empty", map[string]string{rackLabel: ""})
				missing := createNode(ctx, spec, "missing", nil)
				g1 := createNode(ctx, spec, "g1", map[string]string{rackLabel: "rack-a", "example.com/tier": "gold"})

				Expect(expectRequest(ctx, a1, a2).Spec.Tests).To(Equal([]string{dcgmTest}))
				expectRequest(ctx, b1)
				expectRequest(ctx, empty)
				expectRequest(ctx, missing)
				Expect(expectRequest(ctx, g1).Spec.Tests).To(Equal([]string{ncclTest}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler grouping by label keeps a node in the group it had when it became eligible
		It("keeps a node in its batch when its label value changes", func(ctx SpecContext) {
			spec := specName()
			racks := newNodeRule(spec, "racks", dcgmTest)
			racks.GroupBy = rackLabel
			createPolicy(ctx, spec, racks)
			startReconciler(ctx, period, interceptor.Funcs{})

			a1 := createNode(ctx, spec, "a1", map[string]string{rackLabel: "rack-a"})
			a2 := createNode(ctx, spec, "a2", map[string]string{rackLabel: "rack-a"})
			Consistently(ctx, func(g Gomega) {
				g.Expect(requestsOf(ctx, g, a2.Name)).To(BeEmpty())
			}).WithTimeout(period / 2).Should(Succeed())
			updateNode(ctx, a2.Name, func(node *corev1.Node) { node.Labels[rackLabel] = "rack-b" })

			expectRequest(ctx, a1, a2)
		})
	})

	Context("with a node that leaves its batch", func() {
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler batching new nodes removes ineligible nodes from a pending batch before it is flushed
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler node deletion with a pending batch removes a deleted node from a pending batch before it is flushed
		It("leaves out a node that someone deletes, or that loses its gate taint or its match", func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
			startReconciler(ctx, period, interceptor.Funcs{})

			kept := createNode(ctx, spec, "kept", nil)
			deleted := createNode(ctx, spec, "deleted", nil)
			ungated := createNode(ctx, spec, "ungated", nil)
			unmatched := createNode(ctx, spec, "unmatched", nil)

			Expect(env.Client.Delete(ctx, deleted)).To(Succeed())
			updateNode(ctx, ungated.Name, func(node *corev1.Node) { node.Spec.Taints = nil })
			updateNode(ctx, unmatched.Name, func(node *corev1.Node) { node.Labels[specLabel] = "other" })

			expectCondition(ctx, kept, expectRequest(ctx, kept))
			expectNoRequest(ctx, deleted, ungated, unmatched)
			Expect(conditionOf(ctx, Default, ungated.Name)).To(BeNil())
			Expect(conditionOf(ctx, Default, unmatched.Name)).To(BeNil())
		})

		It("leaves out a node whose rule fails, and tries the node again until the rule passes", func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest,
				"node.metadata.labels['example.com/size'] == 'large'"))
			startReconciler(ctx, period, interceptor.Funcs{})

			large := map[string]string{"example.com/size": "large"}
			kept := createNode(ctx, spec, "kept", large)
			failing := createNode(ctx, spec, "failing", large)
			updateNode(ctx, failing.Name, func(node *corev1.Node) { delete(node.Labels, "example.com/size") })

			expectRequest(ctx, kept)
			expectNoRequest(ctx, failing)

			updateNode(ctx, failing.Name, func(node *corev1.Node) { node.Labels["example.com/size"] = "large" })
			expectRequest(ctx, failing)
		})

		It("keeps the batch and its nodes while the rule of a node fails at the end, until the rule evaluates",
			func(ctx SpecContext) {
				spec := specName()
				createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest,
					"node.metadata.labels['example.com/size'] == 'large'"))

				large := map[string]string{"example.com/size": "large"}
				kept, failing := newNode(spec, "kept", large), newNode(spec, "failing", large)

				startReconciler(ctx, period, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch,
					key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if err := c.Get(ctx, key, obj, opts...); err != nil {
						return err
					}

					if node, ok := obj.(*corev1.Node); ok && node.Name == failing.Name {
						node.Labels["example.com/size"] = "large"
					}

					return nil
				}})

				Expect(env.Client.Create(ctx, kept)).To(Succeed())
				Expect(env.Client.Create(ctx, failing)).To(Succeed())
				updateNode(ctx, failing.Name, func(node *corev1.Node) { delete(node.Labels, "example.com/size") })

				expectNoRequest(ctx, kept, failing)

				updateNode(ctx, failing.Name, func(node *corev1.Node) { node.Labels["example.com/size"] = "large" })
				expectRequest(ctx, kept, failing)
			})
	})

	Context("with a Node that someone creates again", func() {
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler grouping by label drops a member whose Node was recreated under the same name
		It("drops the old member, and puts the new Node into the batch of its own group", func(ctx SpecContext) {
			spec := specName()
			racks := newNodeRule(spec, "racks", dcgmTest)
			racks.GroupBy = rackLabel
			createPolicy(ctx, spec, racks)
			startReconciler(ctx, period, interceptor.Funcs{})

			a1 := createNode(ctx, spec, "a1", map[string]string{rackLabel: "rack-a"})
			a2 := createNode(ctx, spec, "a2", map[string]string{rackLabel: "rack-a"})

			moved := a1.DeepCopy()
			moved.Labels[rackLabel] = "rack-b"
			moved = recreateNode(ctx, moved)

			expectRequest(ctx, a2)
			Expect(expectRequest(ctx, moved).OwnerReferences).To(ConsistOf(ownerOf(moved)))
		})

		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler grouping by label does not mark a Node recreated after its request was committed
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler grouping by label finishes a committed request when its retry has no eligible node
		It("does not mark the new Node for the ValidationRequest of the old Node", func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
			startReconciler(ctx, period, interceptor.Funcs{})

			node := newNode(spec, "node", nil)
			allow := denyStatusUpdates(ctx, node.Name)
			Expect(env.Client.Create(ctx, node)).To(Succeed())

			first := expectRequest(ctx, node)
			Consistently(ctx, func(g Gomega) {
				g.Expect(conditionOf(ctx, g, node.Name)).To(BeNil())
			}).WithTimeout(time.Second).Should(Succeed())

			again := recreateNode(ctx, node)
			allow()

			var second *v1alpha1.ValidationRequest

			Eventually(ctx, func(g Gomega) {
				requests := requestsOf(ctx, g, node.Name)
				g.Expect(requests).To(HaveLen(2))

				for _, request := range requests {
					if request.Name != first.Name {
						second = &request
					}
				}
			}).WithTimeout(timeout).Should(Succeed())

			Expect(second.OwnerReferences).To(ConsistOf(ownerOf(again)))
			expectCondition(ctx, again, second)
		})
	})

	// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler grouping by label flushes the other groups when the flush of one group fails
	// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler grouping by label keeps the members of a failed batch until it flushes
	It("tries a batch again after its end fails, with the same nodes, while the other batches end", func(ctx SpecContext) {
		spec := specName()
		racks := newNodeRule(spec, "racks", dcgmTest)
		racks.GroupBy = rackLabel
		createPolicy(ctx, spec, racks)
		startReconciler(ctx, period, interceptor.Funcs{})

		b1 := newNode(spec, "b1", map[string]string{rackLabel: "rack-b"})
		allow := denyRequests(ctx, b1.Name)

		a1 := createNode(ctx, spec, "a1", map[string]string{rackLabel: "rack-a"})
		Expect(env.Client.Create(ctx, b1)).To(Succeed())
		b2 := createNode(ctx, spec, "b2", map[string]string{rackLabel: "rack-b"})

		expectRequest(ctx, a1)
		expectNoRequest(ctx, b1, b2)

		updateNode(ctx, b2.Name, func(node *corev1.Node) { node.Spec.Taints = nil })
		b3 := createNode(ctx, spec, "b3", map[string]string{rackLabel: "rack-b"})
		allow()

		expectRequest(ctx, b1)
		expectRequest(ctx, b3)
		expectNoRequest(ctx, b2)
	})

	// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler retrying on failures retries updating the newNodeValidation.condition for all nodes in the batch after a failure
	// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler retrying on failures uses the node batch defined in the ValidationRequest after encountering an AlreadyExists error
	It("marks each node of the ValidationRequest of a batch after a failed mark, also a node that left",
		func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
			startReconciler(ctx, period, interceptor.Funcs{})

			first := newNode(spec, "a-first", nil)
			allow := denyStatusUpdates(ctx, first.Name)
			Expect(env.Client.Create(ctx, first)).To(Succeed())
			second := createNode(ctx, spec, "b-second", nil)

			request := expectRequest(ctx, first, second)
			Consistently(ctx, func(g Gomega) {
				g.Expect(conditionOf(ctx, g, first.Name)).To(BeNil())
				g.Expect(conditionOf(ctx, g, second.Name)).To(BeNil())
			}).WithTimeout(time.Second).Should(Succeed())

			updateNode(ctx, first.Name, func(node *corev1.Node) { node.Spec.Taints = nil })
			allow()

			expectCondition(ctx, first, request)
			expectCondition(ctx, second, request)
			Expect(expectRequest(ctx, first, second).Name).To(Equal(request.Name))
		})

	It("builds the batches again after a restart, and creates no second ValidationRequest", func(ctx SpecContext) {
		spec := specName()
		createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
		stop := startReconciler(ctx, period, interceptor.Funcs{})

		validated := createNode(ctx, spec, "validated", nil)
		request := expectRequest(ctx, validated)
		expectCondition(ctx, validated, request)

		pending := createNode(ctx, spec, "pending", nil)
		stop()
		expectNoRequest(ctx, pending)

		startReconciler(ctx, period, interceptor.Funcs{})
		expectCondition(ctx, pending, expectRequest(ctx, pending))
		Expect(expectRequest(ctx, validated).Name).To(Equal(request.Name))
	})

	DescribeTable("creates no second ValidationRequest for the event of its condition write",
		func(ctx SpecContext, batchPeriod time.Duration, stale bool) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))

			var staleNode atomic.Value
			staleNode.Store("")

			startReconciler(ctx, batchPeriod, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch,
				key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}

				if node, ok := obj.(*corev1.Node); ok && stale && node.Name == staleNode.Load() {
					node.Status.Conditions = nil
				}

				return nil
			}})

			node := newNode(spec, "node", nil)
			staleNode.Store(node.Name)
			Expect(env.Client.Create(ctx, node)).To(Succeed())

			request := expectRequest(ctx, node)
			expectCondition(ctx, node, request)

			Consistently(ctx, func(g Gomega) {
				requests := requestsOf(ctx, g, node.Name)
				g.Expect(requests).To(HaveLen(1))
				g.Expect(requests[0].Name).To(Equal(request.Name))
			}).WithTimeout(quiet).Should(Succeed())
		},
		Entry("from a cache that shows the condition, with a batch period", period, false),
		Entry("from a cache that shows the condition, with no batch period", time.Duration(0), false),
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler batching new nodes removes ineligible nodes from the batch at flush time
		Entry("from a stale cache, with a batch period: the end reads the node", period, true),
		// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller_test.go: NodeValidationReconciler batching new nodes removes ineligible nodes from the batch at flush time
		Entry("from a stale cache, with no batch period: the end reads the node", time.Duration(0), true),
	)

	It("reads the status fields of a rule, with quantity() and now() in the rule", func(ctx SpecContext) {
		spec := specName()
		createPolicy(ctx, spec, newNodeRule(spec, "gpu-nodes", dcgmTest,
			"has(node.status.allocatable) && 'nvidia.com/gpu' in node.status.allocatable && "+
				"quantity(node.status.allocatable['nvidia.com/gpu']) > 0",
			"now() - timestamp(node.metadata.creationTimestamp) < duration('1h')"))
		startReconciler(ctx, 0, interceptor.Funcs{})

		node := createNode(ctx, spec, "node", nil)
		expectNoRequest(ctx, node)

		Eventually(ctx, func(g Gomega) {
			current := &corev1.Node{}
			g.Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(node), current)).To(Succeed())
			current.Status.Allocatable = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}
			g.Expect(env.Client.Status().Update(ctx, current)).To(Succeed())
		}).WithTimeout(timeout).Should(Succeed())

		expectRequest(ctx, node)
	})

	It("reads the ResourceSlices of a node in a rule, and checks the node again when its ResourceSlice appears",
		func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "gpu-nodes", dcgmTest,
				"resourceSlices.exists(s, s.spec.driver == 'gpu.nvidia.com' && size(s.spec.devices) > 0)"))
			startReconciler(ctx, 0, interceptor.Funcs{})

			node := createNode(ctx, spec, "node", nil)
			old := newNode(spec, "old", nil)
			old.Spec.Taints = nil
			Expect(env.Client.Create(ctx, old)).To(Succeed())
			expectNoRequest(ctx, node)

			createGPUResourceSlice(ctx, old.Name)
			createGPUResourceSlice(ctx, node.Name)

			expectRequest(ctx, node)
			expectNoRequest(ctx, old)
		})
})

// denyRequests makes the API server deny the create of each ValidationRequest of the node, until the spec calls allow.
func denyRequests(ctx context.Context, node string) (allow func()) {
	GinkgoHelper()

	return deny(ctx, admissionregistrationv1.NamedRuleWithOperations{RuleWithOperations: ruleOf(
		admissionregistrationv1.Create, v1alpha1.GroupVersion.Group, "validationrequests")},
		fmt.Sprintf("!object.spec.targets.exists(t, has(t.name) && t.name == '%s')", node),
		func(ctx context.Context) error {
			return env.Client.Create(ctx, &v1alpha1.ValidationRequest{
				ObjectMeta: metav1.ObjectMeta{Name: "probe-" + node},
				Spec: v1alpha1.ValidationRequestSpec{Targets: []v1alpha1.ValidationTarget{{Name: node}},
					Tests: []string{dcgmTest}}}, client.DryRunAll)
		})
}

// denyStatusUpdates makes the API server deny each update of the status of the Node, until the spec calls allow.
func denyStatusUpdates(ctx context.Context, node string) (allow func()) {
	GinkgoHelper()

	probe := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "probe-" + node}}
	Expect(env.Client.Create(ctx, probe)).To(Succeed())
	DeferCleanup(func(ctx context.Context) { Expect(env.Client.Delete(ctx, probe)).To(Succeed()) })

	return deny(ctx, admissionregistrationv1.NamedRuleWithOperations{
		ResourceNames:      []string{node, probe.Name},
		RuleWithOperations: ruleOf(admissionregistrationv1.Update, "", "nodes/status")}, "false",
		func(ctx context.Context) error {
			current := &corev1.Node{}
			if err := env.Client.Get(ctx, client.ObjectKeyFromObject(probe), current); err != nil {
				return err
			}

			return env.Client.Status().Update(ctx, current, client.DryRunAll)
		})
}

// ruleOf returns the admission rule of the operation on the resource of the API group, in each version.
func ruleOf(operation admissionregistrationv1.OperationType, group,
	resource string) admissionregistrationv1.RuleWithOperations {
	return admissionregistrationv1.RuleWithOperations{Operations: []admissionregistrationv1.OperationType{operation},
		Rule: admissionregistrationv1.Rule{APIGroups: []string{group}, APIVersions: []string{"*"},
			Resources: []string{resource}}}
}
