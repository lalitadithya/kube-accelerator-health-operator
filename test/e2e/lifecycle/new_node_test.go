//go:build e2e

package lifecycle

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

var _ = Describe("New nodes with the gate taint", Ordered, func() {
	racks := map[string][]string{}

	BeforeAll(func(ctx SpecContext) {
		gate := gateTaint(ctx)

		f.UsePolicies(ctx, newNodePolicy(), smokeTest())

		suffix := utilrand.String(5)

		for _, rack := range []string{"rack-a", "rack-b"} {
			for _, member := range []string{"x", "y"} {
				name := "kwok-new-" + suffix + "-" + rack + "-" + member
				createNewNode(ctx, name, rack, gate, true)
				racks[rack] = append(racks[rack], name)
			}
		}
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: ValidationRequest is automatically created for the new nodes
	It("get one ValidationRequest for each rack, and the condition NewNodeValidated that names it", func(ctx SpecContext) {
		for rack, nodes := range racks {
			request := waitForNewNodeRequest(ctx, nodes)

			Expect(request.Annotations).To(HaveKeyWithValue(v1alpha1.NewNodeRuleAnnotation, "e2e-new-nodes/new-nodes"),
				"the request of %s", rack)
			Expect(request.Spec.Trigger).To(Equal(v1alpha1.ValidationTriggerNewNode), "the request of %s", rack)
			Expect(request.Spec.Tests).To(Equal([]string{smokeTestName}), "the request of %s", rack)

			var owners []string
			for _, owner := range request.OwnerReferences {
				Expect(owner.Kind).To(Equal("Node"), "the request of %s", rack)
				owners = append(owners, owner.Name)
			}

			Expect(owners).To(ConsistOf(nodes), "the owners of the request of %s", rack)

			for _, node := range nodes {
				waitForNewNodeCondition(ctx, node, request.Name)
			}
		}
	})
})

var _ = Describe("A new node that does not meet the readiness criteria", Ordered, func() {
	var node, request string

	BeforeAll(func(ctx SpecContext) {
		gate := gateTaint(ctx)

		f.UsePolicies(ctx, newNodePolicy(), smokeTest())

		node = "kwok-new-" + utilrand.String(5) + "-not-ready"
		createNewNode(ctx, node, "rack-c", gate, false)
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: Nodes are blocked in validation-pending by the quarantine annotation
	It("gets a ValidationRequest that starts no test", func(ctx SpecContext) {
		request = waitForNewNodeRequest(ctx, []string{node}).Name
		waitForPhase(ctx, request, v1alpha1.ValidationPhasePending)

		Consistently(ctx, func(g Gomega) {
			vr, err := getValidationRequest(ctx, request)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhasePending))
			g.Expect(vr.Status.TestGroups).To(BeEmpty())
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
	})

	It("starts the test when it gets the label of the readiness criterion", func(ctx SpecContext) {
		Expect(f.SetNodeLabels(ctx, node, map[string]string{readyLabel: "true"})).To(Succeed())

		Eventually(ctx, func(g Gomega) {
			vr, err := getValidationRequest(ctx, request)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(vr.Status.TestGroups).To(ContainElement(HaveField("Attempts", Not(BeEmpty()))),
				"the ValidationRequest %s: %s", request, describeRequest(vr))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})
})

// newNodePolicy returns the LifecyclePolicy of the new nodes: the smoke test on the nodes with newNodeLabel, by rack.
func newNodePolicy() *v1alpha1.LifecyclePolicy {
	return &v1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-new-nodes"},
		Spec: v1alpha1.LifecyclePolicySpec{Rules: []v1alpha1.LifecycleRule{{
			Name:    "new-nodes",
			Trigger: v1alpha1.LifecycleTriggerNewNode,
			Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode,
				Expression: "'" + newNodeLabel + "' in node.metadata.labels"}}},
			Tests:   []v1alpha1.ValidationTestReference{{Name: smokeTestName}},
			GroupBy: rackLabel,
		}}},
	}
}
