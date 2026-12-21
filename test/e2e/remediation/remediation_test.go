//go:build e2e

package remediation

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// laterReason is the reason of the failure that arrives while the RemediationRequest runs: XID 48 of NVSentinel.
const laterReason = "GpuDoubleBitEccError"

// NVSentinel: fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated
var _ = Describe("The remediation of a failed node", Ordered, func() {
	var (
		node   string
		first  *v1alpha1.RemediationRequest
		states *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)

		states = f.RecordStates(ctx, node)
	})

	// NVSentinel: fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated: new CR should be created on the same node after success
	It("creates a RemediationRequest after the drain, and waits for the end of the failure", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))
		waitForQuarantine(ctx, node)
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		first = f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node, framework.NodeSelector(node),
			framework.DefaultAction))
		Expect(first.Spec.ImpactSelector).To(Equal(framework.NodeSelector(node)))
		Expect(first.Spec.RecoveryAction).To(Equal(framework.DefaultAction))
		Expect(requestUIDs(ctx, node)).To(ConsistOf(first.UID), "the Incident must control the request")

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		Expect(f.CompleteRemediationRequest(ctx, first.Name, true, "The node rebooted")).To(Succeed())
		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
			HavePrefix("Step 2")), "the remediation waits for the failure to resolve")

		expectRemediation(ctx, node, planOf(v1alpha1.IncidentTypeNodeFailed, framework.NodeSelector(node), rebootStep))
	})

	// NVSentinel: fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated: new CR should be created on the same node after success
	It("releases the node with no test after the failure ends, and deletes the Incident", func(ctx SpecContext) {
		Expect(f.ResolveNode(ctx, node)).To(Succeed())

		released := waitForRelease(ctx, node, states)
		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(
			Equal(v1alpha1.ReasonSucceeded))
	})

	// NVSentinel: fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated: new CR should be created on the same node after success
	It("creates a new RemediationRequest for a new failure of the node after the release", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))
		waitForQuarantine(ctx, node)

		second := waitForNewRemediationRequest(ctx, node, first.UID)
		Expect(second.Name).To(Equal(first.Name))
		Expect(second.Spec.ImpactSelector).To(Equal(framework.NodeSelector(node)))
		Expect(second.Spec.RecoveryAction).To(Equal(framework.DefaultAction))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		Expect(f.CompleteRemediationRequest(ctx, second.Name, true, "The node rebooted")).To(Succeed())
		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
			HavePrefix("Step 2")), "the remediation waits for the failure to resolve")
	})
})

// The first step of both failures reboots the node, so they share one RemediationRequest, and the node reboots once.
// NVSentinel: fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion
var _ = Describe("A failure that arrives while a RemediationRequest runs", Ordered, func() {
	var (
		node   string
		first  *v1alpha1.RemediationRequest
		states *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)

		states = f.RecordStates(ctx, node)
	})

	// NVSentinel: fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion: event received while CR is InProgress is remediated after the CR completes
	It("does not change the remediation while its RemediationRequest runs", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))
		waitForQuarantine(ctx, node)

		first = f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node, framework.NodeSelector(node),
			framework.DefaultAction))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		Expect(meta.FindStatusCondition(first.Status.Conditions, v1alpha1.ConditionSucceeded)).To(BeNil())

		second := framework.DeviceSelector(framework.GPU, "GPU-1")
		f.Report(ctx, framework.NewIncident(node).WithDevice(second.Kind, second.Match).WithReason(laterReason))

		Eventually(ctx, func(g Gomega) {
			incident, err := f.GetIncident(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(incident.Spec.Incidents).To(ContainElement(And(HaveField("Type", v1alpha1.IncidentTypeNodeFailed),
				HaveField("Impact", ConsistOf(openNodeImpact(framework.DefaultReason), openNodeImpact(laterReason))))))
			g.Expect(incident.Spec.Incidents).To(HaveEach(Or(HaveField("Type", v1alpha1.IncidentTypeNodeFailed),
				HaveField("Impact", BeEmpty()))), "the failure of the GPU whose first step reboots is a node failure")
			g.Expect(incident.Status.Remediation).To(HaveField("ObservedGeneration", incident.Generation),
				"the remediation plans the generation of the later failure")
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		consistentlyRemediationRequests(ctx, node, first.UID)
		expectRemediation(ctx, node, planOf(v1alpha1.IncidentTypeNodeFailed, framework.NodeSelector(node), rebootStep))

		condition := f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		Expect(condition).NotTo(BeNil())
		Expect(condition.Reason).To(Equal(v1alpha1.ReasonInProgress))
	})

	// NVSentinel: fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion: event received while CR is InProgress is remediated after the CR completes
	It("waits for the end of both failures after the success of the RemediationRequest, and creates no other request",
		func(ctx SpecContext) {
			Expect(f.CompleteRemediationRequest(ctx, first.Name, true, "The node rebooted")).To(Succeed())

			Eventually(ctx, func() *metav1.Condition {
				return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
				HavePrefix("Step 2")), "the remediation waits for the failures to resolve")
			consistentlyRemediationRequests(ctx, node, first.UID)
		})

	// NVSentinel: fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion: event received while CR is InProgress is remediated after the CR completes
	It("remediates the failure that arrived during the RemediationRequest with the same reboot, and releases the node",
		func(ctx SpecContext) {
			Expect(f.ResolveNode(ctx, node)).To(Succeed())

			released := waitForRelease(ctx, node, states)
			Expect(meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(And(
				Not(BeNil()), HaveField("Reason", v1alpha1.ReasonSucceeded),
				HaveField("Message", "Remediated with no test: Node "+node)))
		})
})
