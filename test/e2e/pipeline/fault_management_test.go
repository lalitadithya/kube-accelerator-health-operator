//go:build e2e

package pipeline

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain
var _ = Describe("A node whose failure ends during its drain", Ordered, func() {
	var (
		node, namespace string
		pods            []string
		start           time.Time
		states          *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		namespace = f.CreateNamespace(ctx, deleteTimeoutPrefix)

		states = f.RecordStates(ctx, node)
	})

	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: create pods and trigger drain
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: wait for deleteAfterTimeout timer to start
	It("drains the pods of the mode DeleteAfterTimeout for a failure", func(ctx SpecContext) {
		pods = f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		start = drainStart(ctx, node)
	})

	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: send healthy event before deleteAfterTimeout expires
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: pods remain after drain abort
	It("stops the drain at the release when the failure ends before the timeout, and keeps the pods after the timeout",
		func(ctx SpecContext) {
			Expect(time.Now()).To(BeTemporally("<", start.Add(deleteAfterTimeout)))

			f.Report(ctx, gpuFailure(node, gpu0, reboot).Resolved())

			consistentlyPodsRunning(ctx, namespace, pods, pastTimeout(start))
		})

	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: node gets uncordoned after healthy event
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: drain label cleared after recovery
	It("skips the remediation and the validation, then releases the node, and deletes the Incident",
		func(ctx SpecContext) {
			released := states.WaitForDeletion(ctx)
			waitForCordon(ctx, node, false)

			Expect(meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(BeNil(),
				"no remediation ran, so the quarantine lifts at once")
			Expect(released.Status.Remediation).To(BeNil(), "no remediation")
			Expect(meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionQuarantined)).To(And(
				HaveField("Reason", v1alpha1.ReasonUnquarantined), HaveField("Message", "Unquarantined")))
			Expect(remediationRequestsOfNode(ctx, node)).To(BeEmpty())
		})
})

// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation
var _ = Describe("A node that someone uncordons during its drain", Ordered, func() {
	var (
		node, namespace string
		pods            []string
		start           time.Time
		quarantine      *v1alpha1.QuarantineStatus
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		namespace = f.CreateNamespace(ctx, deleteTimeoutPrefix)
	})

	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: create pods and trigger drain
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: wait for deleteAfterTimeout timer to start
	It("drains the pods of the mode DeleteAfterTimeout for a failure", func(ctx SpecContext) {
		pods = f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		quarantine = getIncident(ctx, node).Status.Quarantine
		start = drainStart(ctx, node)
	})

	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: manually uncordon the node
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify FQ detects manual uncordon and sets annotation
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonCancelsEveryEventOfTheSession
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonCancelsEveryEventOfTheSession: two events on different GPUs form one session
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonCancelsEveryEventOfTheSession: manual uncordon cancels both events
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonWithFaultRemediation
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonWithFaultRemediation: create pods and trigger quarantine
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonWithFaultRemediation: verify fault remediation creates CR
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonWithFaultRemediation: manually uncordon the node
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonWithFaultRemediation: verify FR clears remediation state annotation
	It("cordons the node again when the operator uncordons it, and keeps the quarantine", func(ctx SpecContext) {
		Expect(f.Cordon(ctx, node, false)).To(Succeed())

		waitForCordon(ctx, node, true)

		incident := getIncident(ctx, node)
		Expect(v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
			Equal(v1alpha1.ReasonSucceeded))
		Expect(incident.Status.Quarantine).To(Equal(quarantine))
	})

	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify ND stops draining (label removed)
	It("goes on with the drain", func(ctx SpecContext) {
		Consistently(ctx, func() string {
			return conditionReason(ctx, node, v1alpha1.ConditionDrained)
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Equal(v1alpha1.ReasonInProgress))
		Expect(drainStart(ctx, node)).To(BeTemporally("==", start))
	})

	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify pods survive past deleteAfterTimeout deadline
	It("deletes the pods after the timeout, and completes the drain", func(ctx SpecContext) {
		f.WaitForPodsDeleted(ctx, namespace, pods)
		Expect(time.Now()).To(BeTemporally(">=", start.Add(deleteAfterTimeout)))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})

	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify FR never created CR for cancelled drain
	It("requests the reboot of the node", func(ctx SpecContext) {
		name := framework.RemediationRequestName(node, framework.NodeSelector(node), reboot)
		Expect(f.WaitForRemediationRequest(ctx, name).Spec.RecoveryAction).To(Equal(reboot))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
	})
})

var _ = Describe("A node whose Incident someone deletes during its remediation", Ordered, func() {
	var (
		node, namespace string
		request         string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		request = framework.RemediationRequestName(node, framework.NodeSelector(node), reboot)
		namespace = f.CreateNamespace(ctx, immediatePrefix)
	})

	It("cordons the node, evicts its pods, and requests the reboot of the node", func(ctx SpecContext) {
		pods := f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		waitForCordon(ctx, node, true)

		f.WaitForPodsDeleted(ctx, namespace, pods)
		Expect(f.WaitForRemediationRequest(ctx, request).Spec.RecoveryAction).To(Equal(reboot))
		Expect(f.SetRemediationRequestConditions(ctx, request, metav1.Condition{
			Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionTrue, Reason: "Accepted",
			Message: "Rebooting the node",
		})).To(Succeed())

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
	})

	It("keeps the node cordoned when someone deletes the Incident, and the Incident and its request go",
		func(ctx SpecContext) {
			incident := getIncident(ctx, node)
			Expect(v1alpha1.IncidentResolved(&incident.Spec)).To(BeFalse())

			Expect(f.DeleteAndWait(ctx, incident)).To(Succeed())
			Expect(f.WaitForGone(ctx, &v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})).
				To(Succeed())

			n, err := f.GetNode(ctx, node)
			Expect(err).NotTo(HaveOccurred())
			Expect(n.Spec.Unschedulable).To(BeTrue(), "a deleted Incident leaves its Node as it is")

			Expect(f.Cordon(ctx, node, false)).To(Succeed(), "an operator releases the node")
		})
})
