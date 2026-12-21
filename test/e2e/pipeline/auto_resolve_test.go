//go:build e2e

package pipeline

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The agent sends a failure with validation tests once, and never its end: the passed test of the reboot ends it.
var _ = Describe("A failure with validation tests, whose end the agent does not send", Ordered, func() {
	var (
		node, request string
		states        *framework.StateRecorder
		released      *v1alpha1.Incident
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		request = framework.RemediationRequestName(node, framework.NodeSelector(node), reboot)

		states = f.RecordStates(ctx, node)
	})

	It("opens a failure of the node that the validation resolves, and cordons the node", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node).WithTests(dcgmDiagTest))
		waitForCordon(ctx, node, true)

		Expect(getIncident(ctx, node).Spec.Incidents).To(onlyNodeFailure(node, And(
			nodeImpact(framework.DefaultReason, false), HaveField("AutoResolveOnValidation", true),
			HaveField("ValidationTests", Equal([]string{dcgmDiagTest})))))
	})

	It("requests the reboot of the node", func(ctx SpecContext) {
		Expect(f.WaitForRemediationRequest(ctx, request).Spec.RecoveryAction).To(Equal(reboot))
		Expect(f.CompleteRemediationRequest(ctx, request, true, "The node rebooted")).To(Succeed())
	})

	It("validates the node with the test of the reboot, and the passed test resolves the failure",
		func(ctx SpecContext) {
			released = states.WaitForDeletion(ctx)

			Expect(meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(And(
				Not(BeNil()), HaveField("Reason", v1alpha1.ReasonSucceeded),
				HaveField("Message", "Remediated and validated: Node "+node)))
			Expect(released.Status.Remediation).To(And(HaveField("Plan.Tests", Equal([]string{dcgmDiagTest})),
				HaveField("Plan.Targets", ConsistOf(HaveField("Tests", Equal([]string{dcgmDiagTest}))))))
			Expect(released.Spec.Incidents).To(onlyNodeFailure(node, And(
				nodeImpact(framework.DefaultReason, true), HaveField("AutoResolveOnValidation", true))))
		})

	It("releases the node before the TTL controller deletes the Incident", func(ctx SpecContext) {
		waitForCordon(ctx, node, false)

		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
			Equal(v1alpha1.ReasonUnquarantined))
	})

	It("goes through each state of the pipeline in order", func(ctx SpecContext) {
		Eventually(ctx, func() error {
			return framework.InOrder(states.States(), framework.StateQuarantined, framework.StateDrainSucceeded,
				framework.StateRemediating, framework.StateRemediationSucceeded, framework.StateReleased)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		Expect(states.States()).NotTo(ContainElement(framework.StateRemediationFailed))
	})
})
