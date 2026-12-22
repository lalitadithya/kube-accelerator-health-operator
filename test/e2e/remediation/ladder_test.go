//go:build e2e

package remediation

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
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

var _ = Describe("A recovery ladder whose next step reboots the node", Ordered, func() {
	var (
		node, reboot string
		gpu          v1alpha1.EntitySelector
		fault        *framework.IncidentBuilder
		states       *framework.StateRecorder
		copied       v1alpha1.Impact
	)

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)
		gpu = framework.DeviceSelector(framework.GPU, ladderGPU)
		reboot = framework.RemediationRequestName(node, framework.NodeSelector(node), framework.DefaultAction)
		fault = framework.NewIncident(node).WithDevice(framework.GPU, ladderGPU).WithReason(ladderReason).
			WithLadder(framework.Step(incidentv1.ScopeType_DEVICE, framework.ComponentReset),
				framework.Step(incidentv1.ScopeType_NODE, framework.DefaultAction))
		states = f.RecordStates(ctx, node)
		copied = v1alpha1.Impact{Entity: v1alpha1.EntityOf(gpu), Reason: ladderReason,
			Agent:          framework.Namespace + "/" + framework.ServiceAccountOf(framework.Incident),
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: framework.DefaultAction}}}
	})

	It("copies the failure of the GPU to NodeFailed when the reset of the GPU fails", func(ctx SpecContext) {
		f.Report(ctx, fault)
		waitForQuarantine(ctx, node)

		reset := framework.RemediationRequestName(node, gpu, framework.ComponentReset)
		f.WaitForRemediationRequest(ctx, reset)
		Expect(f.CompleteRemediationRequest(ctx, reset, false, "The reset failed")).To(Succeed())

		Eventually(ctx, func(g Gomega) {
			incident, err := f.GetIncident(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(incident.Status.Remediation).NotTo(BeNil())
			g.Expect(incident.Status.Remediation.Requests).To(ConsistOf(v1alpha1.StageRequest{
				Type: v1alpha1.StageRequestEscalation, IncidentType: v1alpha1.IncidentTypeDeviceFailed,
				Agent: framework.ReporterAgent, Entity: v1alpha1.EntityOf(gpu), Reason: ladderReason}))
			g.Expect(incident.Spec.Incidents).To(ContainElement(And(
				HaveField("Type", v1alpha1.IncidentTypeNodeFailed), HaveField("Impact", ConsistOf(copied)))))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})

	It("drains the whole node, and asks for the reboot of the node", func(ctx SpecContext) {
		Eventually(ctx, func(g Gomega) {
			incident, err := f.GetIncident(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(incident.Status.Drain).To(And(Not(BeNil()),
				HaveField("Plan", And(Not(BeNil()), HaveField("Type", v1alpha1.IncidentTypeNodeFailed),
					HaveField("Devices", BeEmpty())))))
			g.Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionDrained)).To(And(
				Not(BeNil()), HaveField("Reason", v1alpha1.ReasonSucceeded),
				HaveField("ObservedGeneration", incident.Status.Drain.ObservedGeneration)))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		request := f.WaitForRemediationRequest(ctx, reboot)
		Expect(request.Spec.ImpactSelector).To(Equal(framework.NodeSelector(node)))
		Expect(request.Spec.RecoveryAction).To(Equal(framework.DefaultAction))
	})

	It("resolves the copy after the reboot and the end of the failure of the GPU, and releases the node",
		func(ctx SpecContext) {
			Expect(f.CompleteRemediationRequest(ctx, reboot, true, "The node rebooted")).To(Succeed())
			f.Report(ctx, fault.Resolved())

			released := waitForRelease(ctx, node, states)
			Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(
				Equal(v1alpha1.ReasonSucceeded))
			copied.Resolved = true
			Expect(released.Spec.Incidents).To(ContainElement(And(HaveField("Type", v1alpha1.IncidentTypeNodeFailed),
				HaveField("Impact", ConsistOf(copied)))))
		})
})
