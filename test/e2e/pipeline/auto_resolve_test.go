//go:build e2e

package pipeline

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The agent sends a failure with validation tests once, and never its end: the passed test of the reboot ends it.
var _ = Describe("A failure with validation tests, whose end the agent does not send", Ordered, func() {
	var (
		nodeName, remediationRequestName string
		states                           *framework.StateRecorder
		released                         *incidentv1alpha1.Incident
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, defaultPolicies()...)

		nodeName = f.SelectNode(ctx, framework.KWOK)
		remediationRequestName = framework.RemediationRequestName(nodeName, framework.NodeSelector(nodeName), reboot)

		states = f.RecordStates(ctx, nodeName)
	})

	It("opens an impact of the node that the validation resolves, and cordons the node", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(nodeName).WithTests(dcgmDiagTest))
		waitForCordon(ctx, nodeName, true)

		entries := getIncident(ctx, nodeName).Spec.Incidents
		Expect(entries).To(onlyNodeFailedEntry(nodeName, And(
			nodeImpact(framework.DefaultReason, false),
			HaveField("ValidationTests", Equal([]string{dcgmDiagTest})),
		)))
	})

	It("requests the reboot of the node", func(ctx SpecContext) {
		Expect(f.WaitForRemediationRequest(ctx, remediationRequestName).Spec.RecoveryAction).To(Equal(reboot))
		Expect(f.CompleteRemediationRequest(ctx, remediationRequestName, true, "The node rebooted")).To(Succeed())
	})

	It("validates the node with the test of the reboot, and the passed test resolves the impact",
		func(ctx SpecContext) {
			released = states.WaitForDeletion(ctx)

			remediated := meta.FindStatusCondition(released.Status.Conditions, incidentv1alpha1.ConditionRemediated)
			Expect(remediated).To(And(
				Not(BeNil()),
				HaveField("Reason", incidentv1alpha1.ReasonSucceeded),
				HaveField("Message", "Remediated and validated: Node "+nodeName),
			))
			Expect(released.Status.Remediation).To(And(
				HaveField("Plan.Tests", Equal([]string{dcgmDiagTest})),
				HaveField("Plan.Targets", ConsistOf(HaveField("Tests", Equal([]string{dcgmDiagTest})))),
			))
			Expect(released.Spec.Incidents).To(onlyNodeFailedEntry(nodeName, And(
				nodeImpact(framework.DefaultReason, true),
				HaveField("ValidationTests", Equal([]string{dcgmDiagTest})),
			)))
		})

	It("releases the node before the incident controller deletes the Incident", func(ctx SpecContext) {
		waitForCordon(ctx, nodeName, false)

		quarantinedReason := incidentv1alpha1.ConditionReason(
			released.Status.Conditions,
			incidentv1alpha1.ConditionQuarantined,
		)
		Expect(quarantinedReason).To(Equal(incidentv1alpha1.ReasonUnquarantined))
	})
})
