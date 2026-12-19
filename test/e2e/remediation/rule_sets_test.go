//go:build e2e

package remediation

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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
	// The pipeline stops at the remediation: the stage writes no condition Remediated and no remediation section. The
	// stop on the health event and the state label `remediation-stopped` of NVSentinel have no replacement.
	It("quarantines and drains a node that the rule matches, but writes nothing and creates no RemediationRequest",
		func(ctx SpecContext) {
			f.Report(ctx, framework.NewIncident(node))
			waitForQuarantine(ctx, node)
			f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			consistentlyRemediationRequests(ctx, node)

			err := f.Client.Get(ctx, types.NamespacedName{Name: framework.RemediationRequestName(node, 1)},
				&v1alpha1.RemediationRequest{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a stopped remediation must not create a RemediationRequest")

			incident, err := f.GetIncident(ctx, node)
			Expect(err).NotTo(HaveOccurred())
			Expect(f.Condition(ctx, node, v1alpha1.ConditionRemediated)).To(BeNil(),
				"a stopped remediation writes no condition")
			Expect(incident.Status.Remediation).To(BeNil(), "a stopped remediation writes no section")

			n, err := f.GetNode(ctx, node)
			Expect(err).NotTo(HaveOccurred())
			Expect(n.Spec.Unschedulable).To(BeTrue(), "a node with a stopped remediation stays cordoned")
		})
})
