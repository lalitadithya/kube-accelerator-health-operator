//go:build e2e

package quarantine

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// optOutLabel with the value "false" takes a node out of optOutPolicy.
const optOutLabel = framework.TestLabelPrefix + "managed"

// optOutPolicy is basicMatchPolicy with a Node rule that skips the nodes with optOutLabel=false.
func optOutPolicy() *incidentv1alpha1.PipelinePolicy {
	policy := basicMatchPolicy()
	policy.Name = "e2e-managed-nodes"

	rule := &policy.Spec.Rules[0]
	rule.Name = "managed-nodes-rule"
	rule.Match.All = append(rule.Match.All, incidentv1alpha1.Rule{
		Kind: incidentv1alpha1.RuleKindNode,
		Expression: "!('" + optOutLabel + "' in node.metadata.labels && " +
			"node.metadata.labels['" + optOutLabel + "'] == 'false')",
	})

	return policy
}

var _ = Describe("Quarantine rules that read the Node", Ordered, func() {
	var optedOutNodeName, controlNodeName string

	BeforeAll(func(ctx SpecContext) {
		optedOutNodeName = f.SelectNode(ctx, framework.KWOK)
		Expect(f.SetNodeLabels(ctx, optedOutNodeName, map[string]string{optOutLabel: "false"})).To(Succeed())

		controlNodeName = f.SelectNode(ctx, framework.KWOK)

		f.UsePolicies(ctx, optOutPolicy())
	})

	// NVSentinel: tests/fault_quarantine_test.go: TestDontCordonNodeWithManagedByNVSentinelFalse
	It("does not quarantine a node with the opt-out label and writes nothing, while it quarantines a node with no "+
		"opt-out label for the same failure",
		func(ctx SpecContext) {
			f.Report(ctx, framework.NewIncident(optedOutNodeName), framework.NewIncident(controlNodeName))

			f.WaitForCondition(
				ctx,
				controlNodeName,
				incidentv1alpha1.ConditionQuarantined,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)
			expectQuarantined(ctx, Default, controlNodeName)

			Consistently(ctx, func(g Gomega) {
				expectNotQuarantined(ctx, g, optedOutNodeName)
				g.Expect(f.Condition(ctx, optedOutNodeName, incidentv1alpha1.ConditionQuarantined)).To(BeNil())
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())
		})
})
