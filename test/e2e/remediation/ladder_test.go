//go:build e2e

package remediation

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The faults of the ladder specs: a GPU of a KWOK node, which only the incidents name.
const (
	// ladderReason is the reason of the GPU faults whose ladders have a second step.
	ladderReason = "GpuNvlinkError"
	// ladderGPU is the GPU of the faults.
	ladderGPU = "gpu-e2e-ladder"
	// contactSupport is the second device action of a ladder: a person repairs the GPU.
	contactSupport = "CONTACT_SUPPORT"
)

var _ = Describe("A recovery ladder with a second device action", Ordered, func() {
	var (
		node   string
		gpu    v1alpha1.EntitySelector
		fault  *framework.IncidentBuilder
		states *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)
		gpu = framework.DeviceSelector(framework.GPU, ladderGPU)
		fault = framework.NewIncident(node).WithDevice(framework.GPU, ladderGPU).WithReason(ladderReason).
			WithLadder(framework.Step(incidentv1.ScopeType_DEVICE, framework.ComponentReset),
				framework.Step(incidentv1.ScopeType_DEVICE, contactSupport))
		states = f.RecordStates(ctx, node)
	})

	It("asks for the second device action when the reset of the GPU fails", func(ctx SpecContext) {
		f.Report(ctx, fault)
		waitForQuarantine(ctx, node)

		reset := framework.RemediationRequestName(node, gpu, framework.ComponentReset)
		f.WaitForRemediationRequest(ctx, reset)
		Expect(f.CompleteRemediationRequest(ctx, reset, false, "The reset failed")).To(Succeed())

		request := f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node, gpu, contactSupport))
		Expect(request.Spec.ImpactSelector).To(Equal(gpu))
		Expect(request.Spec.RecoveryAction).To(Equal(contactSupport))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
	})

	It("releases the node after the second action and the end of the failure", func(ctx SpecContext) {
		Expect(f.CompleteRemediationRequest(ctx, framework.RemediationRequestName(node, gpu, contactSupport), true,
			"The support repaired the GPU")).To(Succeed())
		f.Report(ctx, fault.Resolved())

		released := waitForRelease(ctx, node, states)
		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(
			Equal(v1alpha1.ReasonSucceeded))
	})
})

var _ = Describe("A recovery ladder whose next step is wider than the failure", Ordered, func() {
	var (
		node  string
		gpu   v1alpha1.EntitySelector
		fault *framework.IncidentBuilder
	)

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)
		gpu = framework.DeviceSelector(framework.GPU, ladderGPU)
		fault = framework.NewIncident(node).WithDevice(framework.GPU, ladderGPU).WithReason(ladderReason).
			WithLadder(framework.Step(incidentv1.ScopeType_DEVICE, framework.ComponentReset),
				framework.Step(incidentv1.ScopeType_NODE, framework.DefaultAction))
	})

	It("stops the remediation with DrainEscalationRequired when the reset fails and the next step reboots the node",
		func(ctx SpecContext) {
			f.Report(ctx, fault)
			waitForQuarantine(ctx, node)

			reset := framework.RemediationRequestName(node, gpu, framework.ComponentReset)
			f.WaitForRemediationRequest(ctx, reset)
			Expect(f.CompleteRemediationRequest(ctx, reset, false, "The reset failed")).To(Succeed())

			condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse,
				v1alpha1.ReasonDrainEscalationRequired)
			Expect(condition.Message).To(Equal(fmt.Sprintf("The recovery step %s of %s %s acts on the scope NODE, "+
				"which is wider than the failure DeviceFailed", framework.DefaultAction, framework.GPU, ladderGPU)))
			Expect(f.RemediationRequestsOfIncident(ctx, node)).To(ConsistOf(HaveField("Name", reset)),
				"no request for the reboot of the node")
		})

	It("holds the node after the end of the failure", func(ctx SpecContext) {
		f.Report(ctx, fault.Resolved())

		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionQuarantined)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
			HaveField("Status", metav1.ConditionTrue),
			HaveField("Message", "Holding the node: the remediation needs a wider drain")))

		n, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Spec.Unschedulable).To(BeTrue(), "the node %s stays cordoned", node)
		Expect(n.Spec.Taints).To(ContainElement(HaveField("Key", basicMatchTaint.Key)))
	})
})
