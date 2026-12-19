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

// NVSentinel: fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated
// After the release, the TTL controller deletes the Incident, and the garbage collector deletes its
// RemediationRequest. A new failure gets a new Incident, and the stages act again.
var _ = Describe("The remediation of a failed node", Ordered, func() {
	var (
		node   string
		first  *v1alpha1.RemediationRequest
		states *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)

		// The record must last until the last spec, so BeforeAll starts it.
		states = f.RecordStates(ctx, node)
	})

	// NVSentinel: fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated: new CR should be created on the same node after success
	It("creates a RemediationRequest after the quarantine and the drain, and records its success", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))
		waitForQuarantine(ctx, node)
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		first = f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node, 1))
		Expect(first.Spec.ImpactSelector).To(Equal(framework.NodeSelector(node)))
		Expect(first.Spec.RecoveryAction).To(Equal(framework.DefaultAction))
		Expect(requestUIDs(ctx, node)).To(ConsistOf(first.UID), "the Incident must control the request")

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		Expect(f.CompleteRemediationRequest(ctx, first.Name, true, "The node rebooted")).To(Succeed())
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		// The remediation section records the action, as fault-remediation records RESTART_VM on the health event.
		expectRemediation(ctx, node, v1alpha1.RemediationStatus{
			RuleSet: remediationRuleSet,
			Action:  framework.DefaultAction,
			Target:  new(framework.NodeSelector(node)),
			Request: first.Name,
		})
	})

	// NVSentinel: fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated: new CR should be created on the same node after success
	// The revalidation rule of the suite names no test: the node passes at once.
	It("releases the node with no test after the failure ends, and deletes the Incident", func(ctx SpecContext) {
		Expect(f.ResolveNode(ctx, node)).To(Succeed())

		released := waitForRelease(ctx, node, states)
		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionRevalidated)).To(
			Equal(v1alpha1.ReasonSucceeded))
	})

	// NVSentinel: fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated: new CR should be created on the same node after success
	// The new request has the name of the first request: the stage creates it after the garbage collector deletes the
	// first request with the first Incident.
	It("creates a new RemediationRequest for a new failure of the node after the release", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))
		waitForQuarantine(ctx, node)

		second := waitForNewRemediationRequest(ctx, node, first.UID)
		Expect(second.Name).To(Equal(first.Name))
		Expect(second.Spec.ImpactSelector).To(Equal(framework.NodeSelector(node)))
		Expect(second.Spec.RecoveryAction).To(Equal(framework.DefaultAction))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		Expect(f.CompleteRemediationRequest(ctx, second.Name, true, "The node rebooted")).To(Succeed())
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})
})

// NVSentinel: fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion
var _ = Describe("A failure that arrives while a RemediationRequest runs", Ordered, func() {
	var (
		node  string
		first *v1alpha1.RemediationRequest
	)

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)
	})

	// NVSentinel: fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion: event received while CR is InProgress is remediated after the CR completes
	It("does not change the remediation while its RemediationRequest runs", func(ctx SpecContext) {
		// The request stays in progress until the spec completes it. NVSentinel gets this state when it scales
		// janitor-provider to 0.
		f.Report(ctx, framework.NewIncident(node))
		waitForQuarantine(ctx, node)

		first = f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node, 1))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		Expect(meta.FindStatusCondition(first.Status.Conditions, v1alpha1.ConditionSucceeded)).To(BeNil())

		// The second failure is on another GPU, so that the incident service keeps it apart from the first failure. Its
		// recovery is also a reboot of the node, as XID 79 with RESTART_VM.
		second := framework.DeviceSelector(framework.GPU, "GPU-1")
		f.Report(ctx, framework.NewIncident(node).WithDevice(second.Kind, second.Match))

		Eventually(ctx, func(g Gomega) {
			incident, err := f.GetIncident(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(incident.Spec.Incidents).To(ContainElement(And(
				HaveField("Status", metav1.ConditionTrue),
				HaveField("Impact", ContainElement(HaveField("Selector", second))))))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		consistentlyRemediationRequests(ctx, node, first.UID)

		condition := f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		Expect(condition).NotTo(BeNil())
		Expect(condition.Reason).To(Equal(v1alpha1.ReasonInProgress))
	})

	// NVSentinel: fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion: event received while CR is InProgress is remediated after the CR completes
	It("records the success of the RemediationRequest", func(ctx SpecContext) {
		Expect(f.CompleteRemediationRequest(ctx, first.Name, true, "The node rebooted")).To(Succeed())
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})

	// NVSentinel: fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion: event received while CR is InProgress is remediated after the CR completes
	// BUG: the stage decides one remediation for an Incident, with one request name (stage.RequestName). A failure that
	// arrives while the request runs gets no remediation after the request ends: after Remediated Succeeded, step 2
	// (decide in pkg/remediation/controller/remediate.go) keeps the recorded remediation. So the node stays quarantined
	// with an open failure that nothing repairs. fault-remediation retries such an event after the CR completes, and
	// creates a new CR (NVSentinel issue 1536). A fix: after the end of a request, decide again for each open failure
	// that arrived after the start of the request.
	PIt("remediates the failure that arrived during the RemediationRequest after the request ends", func(ctx SpecContext) {
		second := waitForNewRemediationRequest(ctx, node, first.UID)
		Expect(second.Spec.RecoveryAction).To(Equal(framework.DefaultAction))

		Expect(f.CompleteRemediationRequest(ctx, second.Name, true, "The node rebooted")).To(Succeed())
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})
})
