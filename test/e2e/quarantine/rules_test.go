//go:build e2e

package quarantine

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// basicMatchTaint is the taint of the rule of basicMatchPolicy, as the taint of basic-matching-configmap.yaml of
// NVSentinel.
var basicMatchTaint = corev1.Taint{Key: "AggregatedNodeHealth", Value: "False", Effect: corev1.TaintEffectNoSchedule}

// basicMatchPolicy is the PipelinePolicy of basic-matching-configmap.yaml of NVSentinel. Its rule cordons and taints
// a node for a failure with the default reason of the tests. The rule has only a quarantine section.
func basicMatchPolicy() *v1alpha1.PipelinePolicy {
	return &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-basic-match"},
		Spec: v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{{
			Name: "basic-match-rule",
			Match: v1alpha1.Match{All: []v1alpha1.Rule{{
				Kind:       v1alpha1.RuleKindIncident,
				Expression: "incident.impact.exists(i, '" + framework.DefaultReason + "' in i.reasons)",
			}}},
			Quarantine: &v1alpha1.QuarantineSection{
				Enabled: true,
				Cordon:  &v1alpha1.Cordon{},
				Taint:   &basicMatchTaint,
			},
		}}},
	}
}

var _ = Describe("Quarantine rules", Ordered, func() {
	var node string

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, []string{framework.Quarantine}, basicMatchPolicy())
	})

	BeforeEach(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)
	})

	// NVSentinel: fault_quarantine_test.go: TestDontCordonIfEventDoesntMatchCELExpression
	It("does not quarantine a node for a failure that no rule matches", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node).WithReason("UnknownCheck"))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionFalse, v1alpha1.ReasonStopped)

		Consistently(ctx, func(g Gomega) {
			n, err := f.GetNode(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(n.Spec.Unschedulable).To(BeFalse())
			g.Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
	})

	It("quarantines a node for a failure that a rule matches, and releases it after the failure ends", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		n, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Spec.Unschedulable).To(BeTrue())
		Expect(n.Spec.Taints).To(ContainElement(And(HaveField("Key", basicMatchTaint.Key),
			HaveField("Value", basicMatchTaint.Value), HaveField("Effect", basicMatchTaint.Effect))))

		f.Report(ctx, framework.NewIncident(node).Resolved())

		Eventually(ctx, func(g Gomega) {
			n, err := f.GetNode(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(n.Spec.Unschedulable).To(BeFalse())
			g.Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})
})
