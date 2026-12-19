//go:build e2e

package quarantine

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// optOutLabel with the value "false" takes a node out of the rule of optOutPolicy. It stands for the label
// k8saas.nvidia.com/ManagedByNVSentinel of NVSentinel. It has the test prefix, so the cleanup of the node removes it.
const optOutLabel = framework.TestLabelPrefix + "managed"

// optOutPolicy is the PipelinePolicy of managed-by-nvsentinel-configmap.yaml of NVSentinel. Its rule is the rule of
// basicMatchPolicy, with a Node rule that skips a node with optOutLabel=false.
func optOutPolicy() *v1alpha1.PipelinePolicy {
	policy := basicMatchPolicy()
	policy.Name = "e2e-managed-nodes"

	rule := &policy.Spec.Rules[0]
	rule.Name = "managed-nodes-rule"
	rule.Match.All = append(rule.Match.All, v1alpha1.Rule{
		Kind: v1alpha1.RuleKindNode,
		Expression: "!('" + optOutLabel + "' in node.metadata.labels && node.metadata.labels['" + optOutLabel +
			"'] == 'false')",
	})

	return policy
}

var _ = Describe("Quarantine rules that read the Node", Ordered, func() {
	var optedOut, control string

	BeforeAll(func(ctx SpecContext) {
		// As in NVSentinel, the label goes on the node before the restart of the controller. Thus the first pass of
		// the controller reads the label from its cache.
		optedOut = f.SelectNode(ctx, framework.KWOK)
		Expect(f.SetNodeLabels(ctx, optedOut, map[string]string{optOutLabel: "false"})).To(Succeed())

		control = f.SelectNode(ctx, framework.KWOK)

		f.UsePolicies(ctx, []string{framework.Quarantine}, optOutPolicy())
	})

	// NVSentinel: fault_quarantine_test.go: TestDontCordonNodeWithManagedByNVSentinelFalse
	// The pipeline stops at the quarantine: the stage writes no condition Quarantined.
	It("does not quarantine a node with the opt-out label, and writes nothing", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(optedOut))

		Consistently(ctx, func(g Gomega) {
			expectNotQuarantined(ctx, g, optedOut)
			g.Expect(f.Condition(ctx, optedOut, v1alpha1.ConditionQuarantined)).To(BeNil())
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
	})

	// This spec is the control of the spec above. The rule quarantines a node with no opt-out label for the same
	// failure. Thus only the label keeps the other node out of quarantine.
	It("quarantines a node with no opt-out label for the same failure", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(control))

		f.WaitForCondition(ctx, control, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		expectQuarantined(ctx, Default, control)
	})
})
