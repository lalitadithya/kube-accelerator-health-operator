//go:build e2e

package remediation

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// NVSentinel: fault_remediation_rule_sets_test.go: TestFaultRemediationStopRuleSet
var _ = Describe("A rule that stops the remediation", Ordered, func() {
	var node string

	BeforeAll(func(ctx SpecContext) {
		// The controller keeps a policy until it starts again. Thus the cleanup restarts it after the deletion of the
		// policy, and the next specs run with the policies of the suite only.
		DeferCleanup(func(ctx context.Context) {
			Expect(f.RestartControllers(ctx, framework.Remediation, framework.Revalidation)).To(Succeed())
		})
		f.UsePolicies(ctx, []string{framework.Remediation, framework.Revalidation}, stopPolicy())

		node = f.SelectNode(ctx, framework.KWOK)
		Expect(f.SetNodeLabels(ctx, node, map[string]string{stopLabel: "true"})).To(Succeed())
	})

	// NVSentinel: fault_remediation_rule_sets_test.go: TestFaultRemediationStopRuleSet: a matched node gets no CR and reads remediation-stopped
	It("quarantines and drains a node that the rule matches, but creates no RemediationRequest", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))
		waitForQuarantine(ctx, node)
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		// The condition Remediated and the remediation section name the rule. They replace the stop on the health
		// event, and the state label `remediation-stopped` of NVSentinel.
		condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse,
			v1alpha1.ReasonStopped)
		Expect(condition.Message).To(ContainSubstring(stopRuleSet))
		expectRemediation(ctx, node, v1alpha1.RemediationStatus{RuleSet: stopRuleSet})

		consistentlyRemediationRequests(ctx, node)

		err := f.Client.Get(ctx, types.NamespacedName{Name: framework.RemediationRequestName(node, 1)},
			&v1alpha1.RemediationRequest{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a stopped remediation must not create a RemediationRequest")

		n, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Spec.Unschedulable).To(BeTrue(), "a node with a stopped remediation stays cordoned")
		Expect(f.Condition(ctx, node, v1alpha1.ConditionRemediated)).To(HaveField("Reason", v1alpha1.ReasonStopped))
	})
})
