//go:build e2e

package pipeline

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain
var _ = Describe("A node whose failure ends during its drain", Ordered, func() {
	var (
		nodeName, namespace string
		pods                []string
		start               time.Time
		states              *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, defaultPolicies()...)

		nodeName = f.SelectNode(ctx, framework.KWOK)
		namespace = f.CreateNamespace(ctx, deleteTimeoutPrefix)

		states = f.RecordStates(ctx, nodeName)
	})

	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: create pods and trigger drain
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: wait for deleteAfterTimeout timer to start
	It("drains the pods of the mode DeleteAfterTimeout for a failure", func(ctx SpecContext) {
		pods = f.CreatePods(ctx, namespace, nodeName, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(nodeName, gpu0, reboot))
		f.WaitForCondition(
			ctx,
			nodeName,
			incidentv1alpha1.ConditionDrained,
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
		)
		start = drainStart(ctx, nodeName)
	})

	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: send healthy event before deleteAfterTimeout expires
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: pods remain after drain abort
	It("stops the drain at the release when the failure ends before the timeout, and keeps the pods after the timeout",
		func(ctx SpecContext) {
			Expect(time.Now()).To(BeTemporally("<", start.Add(deleteAfterTimeout)))

			f.Report(ctx, gpuFailure(nodeName, gpu0, reboot).Resolved())

			consistentlyPodsRunning(ctx, namespace, pods, pastTimeout(start))
		})

	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: node gets uncordoned after healthy event
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: drain label cleared after recovery
	It("skips the remediation and the validation, then releases the node, and deletes the Incident",
		func(ctx SpecContext) {
			released := states.WaitForDeletion(ctx)
			waitForCordon(ctx, nodeName, false)

			remediated := meta.FindStatusCondition(released.Status.Conditions, incidentv1alpha1.ConditionRemediated)
			Expect(remediated).To(BeNil(), "no remediation ran, so the quarantine lifts at once")
			Expect(released.Status.Remediation).To(BeNil(), "no remediation")

			quarantined := meta.FindStatusCondition(released.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
			Expect(quarantined).To(And(
				HaveField("Reason", incidentv1alpha1.ReasonUnquarantined),
				HaveField("Message", "Unquarantined"),
			))
			Expect(remediationRequestsOfNode(ctx, nodeName)).To(BeEmpty())
		})
})

// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation
var _ = Describe("A node that someone uncordons during its drain", Ordered, func() {
	var (
		nodeName, namespace string
		pods                []string
		start               time.Time
		quarantine          *incidentv1alpha1.QuarantineStatus
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, defaultPolicies()...)

		nodeName = f.SelectNode(ctx, framework.KWOK)
		namespace = f.CreateNamespace(ctx, deleteTimeoutPrefix)
	})

	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: create pods and trigger drain
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: wait for deleteAfterTimeout timer to start
	It("drains the pods of the mode DeleteAfterTimeout for a failure", func(ctx SpecContext) {
		pods = f.CreatePods(ctx, namespace, nodeName, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(nodeName, gpu0, reboot))
		f.WaitForCondition(
			ctx,
			nodeName,
			incidentv1alpha1.ConditionDrained,
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
		)
		quarantine = getIncident(ctx, nodeName).Status.Quarantine
		start = drainStart(ctx, nodeName)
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
		Expect(f.Cordon(ctx, nodeName, false)).To(Succeed())

		waitForCordon(ctx, nodeName, true)

		incident := getIncident(ctx, nodeName)
		quarantinedReason := incidentv1alpha1.ConditionReason(
			incident.Status.Conditions,
			incidentv1alpha1.ConditionQuarantined,
		)
		Expect(quarantinedReason).To(Equal(incidentv1alpha1.ReasonSucceeded))
		Expect(incident.Status.Quarantine).To(Equal(quarantine))
	})

	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify ND stops draining (label removed)
	It("goes on with the drain", func(ctx SpecContext) {
		Consistently(ctx, func() string {
			return conditionReason(ctx, nodeName, incidentv1alpha1.ConditionDrained)
		}).
			WithTimeout(framework.NeverTimeout).
			WithPolling(framework.Interval).
			Should(Equal(incidentv1alpha1.ReasonInProgress))

		Expect(drainStart(ctx, nodeName)).To(BeTemporally("==", start))
	})

	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify pods survive past deleteAfterTimeout deadline
	It("deletes the pods after the timeout, and completes the drain", func(ctx SpecContext) {
		f.WaitForPodsDeleted(ctx, namespace, pods)
		Expect(time.Now()).To(BeTemporally(">=", start.Add(deleteAfterTimeout)))

		f.WaitForCondition(
			ctx,
			nodeName,
			incidentv1alpha1.ConditionDrained,
			metav1.ConditionTrue,
			incidentv1alpha1.ReasonSucceeded,
		)
	})

	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify FR never created CR for cancelled drain
	It("requests the reboot of the node", func(ctx SpecContext) {
		remediationRequestName := framework.RemediationRequestName(nodeName, framework.NodeSelector(nodeName), reboot)
		Expect(f.WaitForRemediationRequest(ctx, remediationRequestName).Spec.RecoveryAction).To(Equal(reboot))
		f.WaitForCondition(
			ctx,
			nodeName,
			incidentv1alpha1.ConditionRemediated,
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
		)
	})
})

var _ = Describe("A node whose Incident someone deletes during its remediation", Ordered, func() {
	var (
		nodeName, namespace    string
		remediationRequestName string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, defaultPolicies()...)

		nodeName = f.SelectNode(ctx, framework.KWOK)
		remediationRequestName = framework.RemediationRequestName(nodeName, framework.NodeSelector(nodeName), reboot)
		namespace = f.CreateNamespace(ctx, immediatePrefix)
	})

	It("cordons the node, evicts its pods, and requests the reboot of the node", func(ctx SpecContext) {
		pods := f.CreatePods(ctx, namespace, nodeName, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(nodeName, gpu0, reboot))
		waitForCordon(ctx, nodeName, true)

		f.WaitForPodsDeleted(ctx, namespace, pods)
		Expect(f.WaitForRemediationRequest(ctx, remediationRequestName).Spec.RecoveryAction).To(Equal(reboot))
		Expect(f.SetRemediationRequestConditions(ctx, remediationRequestName, metav1.Condition{
			Type:    incidentv1alpha1.ConditionAccepted,
			Status:  metav1.ConditionTrue,
			Reason:  "Accepted",
			Message: "Rebooting the node",
		})).To(Succeed())

		f.WaitForCondition(
			ctx,
			nodeName,
			incidentv1alpha1.ConditionRemediated,
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
		)
	})

	It("keeps the node cordoned when someone deletes the Incident, and the Incident and its request go",
		func(ctx SpecContext) {
			incident := getIncident(ctx, nodeName)
			Expect(incidentv1alpha1.IncidentResolved(&incident.Spec)).To(BeFalse())

			Expect(f.DeleteAndWait(ctx, incident)).To(Succeed())

			remediationRequest := &incidentv1alpha1.RemediationRequest{
				ObjectMeta: metav1.ObjectMeta{Name: remediationRequestName},
			}
			Expect(f.WaitForGone(ctx, remediationRequest)).To(Succeed())

			node, err := f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Spec.Unschedulable).To(BeTrue(), "a deleted Incident leaves its Node as it is")

			Expect(f.Cordon(ctx, nodeName, false)).To(Succeed(), "an operator releases the node")
		})
})
