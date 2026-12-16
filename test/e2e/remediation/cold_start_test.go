//go:build e2e

package remediation

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// NVSentinel: cold_start_test.go: TestFaultRemediationColdStart
var _ = Describe("The start of the remediation controller", Ordered, func() {
	var node string

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)
	})

	// NVSentinel: cold_start_test.go: TestFaultRemediationColdStart: FR processes missed event via cold-start query
	It("remediates a node that the drain stage drained while the controller did not run", func(ctx SpecContext) {
		replicas, err := f.ScaleController(ctx, framework.Remediation, 0)

		// The cleanup starts the controller again also after a failure, before the cleanup of the node.
		if replicas > 0 {
			DeferCleanup(func(ctx context.Context) {
				_, err := f.ScaleController(ctx, framework.Remediation, replicas)
				Expect(err).NotTo(HaveOccurred())
			})
		}

		Expect(err).NotTo(HaveOccurred())

		f.Report(ctx, framework.NewIncident(node))
		waitForQuarantine(ctx, node)
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		// The Incident waits for the remediation. The prototype has no change stream and no resume token: the
		// controller lists the Incidents when it starts.
		Consistently(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(BeNil())
		consistentlyRemediationRequests(ctx, node)

		_, err = f.ScaleController(ctx, framework.Remediation, replicas)
		Expect(err).NotTo(HaveOccurred())

		request := f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node, 1))
		Expect(request.Spec.ImpactSelector).To(Equal(framework.NodeSelector(node)))
		Expect(request.Spec.RecoveryAction).To(Equal(framework.DefaultAction))

		// The remediation section names the request, as the remediation annotation of the node in NVSentinel.
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		expectRemediation(ctx, node, v1alpha1.RemediationStatus{
			RuleSet: remediationRuleSet,
			Action:  framework.DefaultAction,
			Target:  new(framework.NodeSelector(node)),
			Request: request.Name,
		})
	})
})
