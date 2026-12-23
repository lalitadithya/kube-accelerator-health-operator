//go:build e2e

package remediation

import (
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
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

var _ = Describe("A failed test of a GPU whose next recovery step reboots the node", Ordered, func() {
	var (
		node, reset, reboot string
		gpu                 v1alpha1.EntitySelector
		fault               *framework.IncidentBuilder
		states              *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)
		gpu = framework.DeviceSelector(framework.GPU, ladderGPU)
		reset = framework.RemediationRequestName(node, gpu, framework.ComponentReset)
		reboot = framework.RemediationRequestName(node, framework.NodeSelector(node), framework.DefaultAction)
		fault = framework.NewIncident(node).WithDevice(framework.GPU, ladderGPU).WithReason(gpuTestReason).
			WithLadder(framework.Step(incidentv1.ScopeType_DEVICE, framework.ComponentReset),
				framework.Step(incidentv1.ScopeType_NODE, framework.DefaultAction))
		states = f.RecordStates(ctx, node)
	})

	It("tests the GPU on its node after the reset of the GPU and the end of the failure", func(ctx SpecContext) {
		f.Report(ctx, fault)
		waitForQuarantine(ctx, node)

		f.WaitForRemediationRequest(ctx, reset)
		Expect(f.CompleteRemediationRequest(ctx, reset, true, "The GPU reset")).To(Succeed())
		f.Report(ctx, fault.Resolved())

		var requests []v1alpha1.ValidationRequest

		Eventually(ctx, func() ([]v1alpha1.ValidationRequest, error) {
			var err error
			requests, err = f.ValidationRequestsOfNode(ctx, node)

			return requests, err
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveLen(1))
		Expect(requests[0].Name).To(Equal(reset))
		Expect(requests[0].Spec.Tests).To(Equal([]string{gpuTest}))
	})

	It("fails the remediation when the test of the GPU fails, and holds the node with no reboot",
		func(ctx SpecContext) {
			condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse,
				v1alpha1.ReasonFailed)
			Expect(condition.Message).To(Equal("The ValidationRequest " + reset + " failed: " + gpuTest +
				" Failed: the result does not match passIf"))

			Eventually(ctx, func() *metav1.Condition {
				return f.Condition(ctx, node, v1alpha1.ConditionQuarantined)
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
				HaveField("Status", metav1.ConditionTrue), HaveField("Reason", v1alpha1.ReasonSucceeded),
				HaveField("Message", "Holding the node: the remediation failed")))

			Consistently(ctx, func(g Gomega) {
				incident, err := f.GetIncident(ctx, node)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(incident.Status.Remediation).NotTo(BeNil())
				g.Expect(incident.Status.Remediation.Requests).To(BeEmpty(), "no escalation of the resolved fault")
				g.Expect(f.RemediationRequestsOfIncident(ctx, node)).To(ConsistOf(HaveField("Name", reset)),
					"no RemediationRequest %s of the reboot", reboot)

				n, err := f.GetNode(ctx, node)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(n.Spec.Unschedulable).To(BeTrue(), "the node %s is not cordoned", node)
			}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
		})

	It("releases the node when an operator uncordons it and deletes the Incident", func(ctx SpecContext) {
		Expect(f.UpdateNode(ctx, node, func(n *corev1.Node) {
			n.Spec.Unschedulable = false
			n.Spec.Taints = slices.DeleteFunc(n.Spec.Taints, func(taint corev1.Taint) bool {
				return taint.Key == basicMatchTaint.Key
			})
		})).To(Succeed())
		Expect(f.DeleteAndWait(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}})).To(Succeed())

		deleted := states.WaitForDeletion(ctx)
		Expect(v1alpha1.ConditionReason(deleted.Status.Conditions, v1alpha1.ConditionRemediated)).To(
			Equal(v1alpha1.ReasonFailed))

		n, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Spec.Unschedulable).To(BeFalse())
		Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
	})
})
