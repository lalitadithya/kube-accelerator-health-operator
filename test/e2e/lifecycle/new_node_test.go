//go:build e2e

package lifecycle

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

var _ = Describe("New nodes with the gate taint", Ordered, func() {
	rackNodeNames := map[string][]string{}

	BeforeAll(func(ctx SpecContext) {
		gate := gateTaint(ctx)

		f.UsePolicies(ctx, newNodePolicy(), smokeTest())

		suffix := utilrand.String(5)

		for _, rack := range []string{"rack-a", "rack-b"} {
			for _, member := range []string{"x", "y"} {
				nodeName := "kwok-new-" + suffix + "-" + rack + "-" + member
				createNewNode(ctx, nodeName, rack, gate, true)
				rackNodeNames[rack] = append(rackNodeNames[rack], nodeName)
			}
		}
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: ValidationRequest is automatically created for the new nodes
	It("get one ValidationRequest for each rack, and the condition NewNodeValidated that names it", func(ctx SpecContext) {
		for rack, nodeNames := range rackNodeNames {
			validationRequest := waitForNewNodeRequest(ctx, nodeNames)

			haveRuleAnnotation := HaveKeyWithValue(incidentv1alpha1.NewNodeRuleAnnotation, "e2e-new-nodes/new-nodes")
			Expect(validationRequest.Annotations).To(haveRuleAnnotation, "the request of %s", rack)
			Expect(validationRequest.Spec.Trigger).To(
				Equal(incidentv1alpha1.ValidationTriggerNewNode),
				"the request of %s",
				rack,
			)
			Expect(validationRequest.Spec.Tests).To(Equal([]string{smokeTestName}), "the request of %s", rack)

			var ownerNames []string

			for _, owner := range validationRequest.OwnerReferences {
				Expect(owner.Kind).To(Equal("Node"), "the request of %s", rack)
				ownerNames = append(ownerNames, owner.Name)
			}

			Expect(ownerNames).To(ConsistOf(nodeNames), "the owners of the request of %s", rack)

			for _, nodeName := range nodeNames {
				waitForNewNodeCondition(ctx, nodeName, validationRequest.Name)
			}
		}
	})
})

var _ = Describe("A new node that does not meet the readiness criteria", Ordered, func() {
	var nodeName, validationRequestName string

	BeforeAll(func(ctx SpecContext) {
		gate := gateTaint(ctx)

		f.UsePolicies(ctx, newNodePolicy(), smokeTest())

		nodeName = "kwok-new-" + utilrand.String(5) + "-not-ready"
		createNewNode(ctx, nodeName, "rack-c", gate, false)
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: Nodes are blocked in validation-pending by the quarantine annotation
	It("gets a ValidationRequest that starts no test", func(ctx SpecContext) {
		validationRequestName = waitForNewNodeRequest(ctx, []string{nodeName}).Name
		waitForPhase(ctx, validationRequestName, incidentv1alpha1.ValidationPhasePending)

		Consistently(ctx, func(g Gomega) {
			validationRequest, err := getValidationRequest(ctx, validationRequestName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhasePending))
			g.Expect(validationRequest.Status.TestGroups).To(BeEmpty())
		}).
			WithTimeout(framework.NeverTimeout).
			WithPolling(framework.Interval).
			Should(Succeed())
	})

	It("starts the test when it gets the label of the readiness criterion", func(ctx SpecContext) {
		Expect(f.SetNodeLabels(ctx, nodeName, map[string]string{readyLabel: "true"})).To(Succeed())

		Eventually(ctx, func(g Gomega) {
			validationRequest, err := getValidationRequest(ctx, validationRequestName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(validationRequest.Status.TestGroups).To(
				ContainElement(HaveField("Attempts", Not(BeEmpty()))),
				"the ValidationRequest %s: %s",
				validationRequestName,
				describeRequest(validationRequest),
			)
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Succeed())
	})
})

// newNodePolicy returns the LifecyclePolicy of the new nodes: the smoke test on the nodes with newNodeLabel, by rack.
func newNodePolicy() *incidentv1alpha1.LifecyclePolicy {
	return &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-new-nodes"},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{{
				Name:    "new-nodes",
				Trigger: incidentv1alpha1.LifecycleTriggerNewNode,
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindNode,
						Expression: "'" + newNodeLabel + "' in node.metadata.labels",
					}},
				},
				Tests:   []incidentv1alpha1.ValidationTestReference{{Name: smokeTestName}},
				GroupBy: rackLabel,
			}},
		},
	}
}
