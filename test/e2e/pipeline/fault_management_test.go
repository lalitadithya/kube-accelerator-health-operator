//go:build e2e

package pipeline

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The fault management tests run on a KWOK node, with the policies of the Tilt environment of NVSentinel. This file
// does not port TestDryRunMode: the prototype has no dry run.

// xid80 is the reason of the second failure of TestPartialRecoveryClearsStaleRemediationFailed: XID 80 of NVSentinel.
const xid80 = "Xid80"

// NVSentinel: fault_management_test.go: TestNodeDeletedDuringDrain
// The TTL controller deletes the Incident of a Node that does not exist. The quarantine stage then
// removes its finalizer, so every stage stops. The cleanup of the spec creates the KWOK node again.
var _ = Describe("A node that someone deletes during its drain", Ordered, func() {
	var (
		node, namespace string
		start           time.Time
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		namespace = f.CreateNamespace(ctx, deleteTimeoutPrefix, nil)
	})

	// NVSentinel: fault_management_test.go: TestNodeDeletedDuringDrain: create pod in deleteAfterTimeout namespace
	It("runs a pod of the mode DeleteAfterTimeout on the node", func(ctx SpecContext) {
		pods := f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)
	})

	// NVSentinel: fault_management_test.go: TestNodeDeletedDuringDrain: trigger drain with fatal health event
	It("cordons the node for a failure that a reboot recovers", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		waitForCordon(ctx, node, true)
	})

	// NVSentinel: fault_management_test.go: TestNodeDeletedDuringDrain: wait for draining state
	It("starts the drain", func(ctx SpecContext) {
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		start = drainStart(ctx, node)
	})

	// NVSentinel: fault_management_test.go: TestNodeDeletedDuringDrain: delete node from cluster
	// NVSentinel cancels the drain. Here the TTL controller deletes the Incident, so the drain stops.
	It("deletes the Incident when someone deletes the Node", func(ctx SpecContext) {
		Expect(remediationRequestsOfNode(ctx, node)).To(BeEmpty())
		Expect(f.DeleteNode(ctx, node)).To(Succeed())

		Expect(f.WaitForGone(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}})).To(Succeed())
	})

	// NVSentinel: fault_management_test.go: TestNodeDeletedDuringDrain: verify no RebootNode CR created after timeout
	It("creates no RemediationRequest and no Incident, also after the timeout of the drain", func(ctx SpecContext) {
		consistentlyNoRemediationRequest(ctx, node, max(time.Until(pastTimeout(start)), 0)+framework.NeverTimeout)

		_, err := f.GetIncident(ctx, node)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the node %s has an Incident: %v", node, err)
	})
})

// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain
// The prototype differs on purpose: the end of the failure does not stop the drain. The drain runs to its end. The
// failure ended before the remediation, so the remediation and the validation are Skipped, and the quarantine stage
// releases the node. After the release, the TTL controller deletes the Incident. The specs after the release read the
// last version of the Incident from the record of its states.
var _ = Describe("A node whose failure ends during its drain", Ordered, func() {
	var (
		node, namespace string
		pods            []string
		start           time.Time
		states          *framework.StateRecorder
		released        *v1alpha1.Incident
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		namespace = f.CreateNamespace(ctx, deleteTimeoutPrefix, nil)

		// The record must last until the last spec, so BeforeAll starts it.
		states = f.RecordStates(ctx, node)
	})

	// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain: create pods and trigger drain
	It("drains the pods of the mode DeleteAfterTimeout for a failure", func(ctx SpecContext) {
		pods = f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
	})

	// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain: wait for deleteAfterTimeout timer to start
	// The drain stage writes no event WaitingBeforeForceDelete. The timeout counts from the start of the drain, which
	// the drain section records.
	It("records the start of the timeout", func(ctx SpecContext) {
		start = drainStart(ctx, node)
	})

	// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain: send healthy event before deleteAfterTimeout expires
	It("reports the end of the failure before the timeout", func(ctx SpecContext) {
		Expect(time.Now()).To(BeTemporally("<", start.Add(deleteAfterTimeout)))

		f.Report(ctx, gpuFailure(node, gpu0, reboot).Resolved())
	})

	// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain: pods remain after drain abort
	// The drain goes on after the end of the failure: it deletes the pods after the timeout, and ends.
	It("goes on with the drain, and deletes the pods after the timeout", func(ctx SpecContext) {
		f.WaitForPodsDeleted(ctx, namespace, pods)
		Expect(time.Now()).To(BeTemporally(">=", start.Add(deleteAfterTimeout)))
	})

	// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain: node gets uncordoned after healthy event
	// The failure ended before the remediation: Remediated is Skipped, and Revalidated is Skipped. The node gets no
	// RemediationRequest and no test, and the quarantine stage releases it.
	It("skips the remediation and the validation, then releases the node, and deletes the Incident",
		func(ctx SpecContext) {
			released = states.WaitForDeletion(ctx)
			waitForCordon(ctx, node, false)

			Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(
				Equal(v1alpha1.ReasonSkipped))
			Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionRevalidated)).To(
				Equal(v1alpha1.ReasonSkipped))
			Expect(released.Status.Remediation).To(BeNil(), "no remediation")
			Expect(released.Status.Revalidation).To(BeNil(), "no test")
			Expect(meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionQuarantined)).To(And(
				HaveField("Reason", v1alpha1.ReasonUnquarantined),
				HaveField("Message", "The failures of the node were resolved before their repair: the node gets no "+
					"validation")))
			Expect(remediationRequestsOfNode(ctx, node)).To(BeEmpty())
		})

	// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain: drain label cleared after recovery
	// The drain stage records no cancel: the drain ends with Succeeded before the validation.
	It("records the end of the drain", func(ctx SpecContext) {
		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionDrained)).To(
			Equal(v1alpha1.ReasonSucceeded))
	})
})

// NVSentinel: fault_management_test.go: TestManualUncordonPropagation
var _ = Describe("A node that someone uncordons during its drain", Ordered, func() {
	var (
		node, namespace string
		pods            []string
		start           time.Time
		quarantine      *v1alpha1.QuarantineStatus
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		namespace = f.CreateNamespace(ctx, deleteTimeoutPrefix, nil)
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: create pods and trigger drain
	It("drains the pods of the mode DeleteAfterTimeout for a failure", func(ctx SpecContext) {
		pods = f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		quarantine = getIncident(ctx, node).Status.Quarantine
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: wait for deleteAfterTimeout timer to start
	// The drain stage writes no event WaitingBeforeForceDelete. The drain section records the start of the timeout.
	It("records the start of the timeout", func(ctx SpecContext) {
		start = drainStart(ctx, node)
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: manually uncordon the node
	It("lets the operator uncordon the node", func(ctx SpecContext) {
		Expect(f.Cordon(ctx, node, false)).To(Succeed())
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: verify FQ detects manual uncordon and sets annotation
	// fault-quarantine cancels the quarantine. Here the quarantine stage cordons the node again, and records nothing.
	It("cordons the node again, and keeps the quarantine", func(ctx SpecContext) {
		waitForCordon(ctx, node, true)

		incident := getIncident(ctx, node)
		Expect(v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
			Equal(v1alpha1.ReasonSucceeded))
		Expect(incident.Status.Quarantine).To(Equal(quarantine))
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: verify ND stops draining (label removed)
	// node-drainer stops the drain. Here the quarantine holds, so the drain goes on.
	It("goes on with the drain", func(ctx SpecContext) {
		Consistently(ctx, func() string {
			return conditionReason(ctx, node, v1alpha1.ConditionDrained)
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Equal(v1alpha1.ReasonInProgress))
		Expect(drainStart(ctx, node)).To(BeTemporally("==", start))
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: verify pods survive past deleteAfterTimeout deadline
	// NVSentinel keeps the pods. Here the drain goes on, so it deletes the pods after the timeout.
	It("deletes the pods after the timeout, and completes the drain", func(ctx SpecContext) {
		f.WaitForPodsDeleted(ctx, namespace, pods)
		Expect(time.Now()).To(BeTemporally(">=", start.Add(deleteAfterTimeout)))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: verify FR never created CR for cancelled drain
	// fault-remediation creates no request for the cancelled drain. Here the drain completes, so the remediation
	// stage requests the reboot.
	It("requests the reboot of the node", func(ctx SpecContext) {
		Expect(f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node, 1)).Spec.RecoveryAction).To(
			Equal(reboot))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
	})
})

// NVSentinel: fault_management_test.go: TestManualUncordonCancelsEveryEventOfTheSession
// NVSentinel checks that its datastore records each event of the session as Cancelled. The prototype keeps no state
// for each failure, and does not cancel a quarantine: one condition of the Incident holds the quarantine of all the open
// failures.
var _ = Describe("A node with two failed GPUs that someone uncordons", Ordered, func() {
	var node, namespace string

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		namespace = f.CreateNamespace(ctx, deleteTimeoutPrefix, nil)
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonCancelsEveryEventOfTheSession: two events on different GPUs form one session
	It("quarantines and drains the node once for the failures of two GPUs", func(ctx SpecContext) {
		// The pod keeps the drain in progress, so the quarantine holds at the uncordon.
		pods := f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		start := drainStart(ctx, node)

		f.Report(ctx, gpuFailure(node, gpu1, reboot))

		Consistently(ctx, func(g Gomega) {
			incident, err := f.GetIncident(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(incident.Spec.Incidents).To(ConsistOf(openFailure(v1alpha1.IncidentTypeNodeFailed,
				framework.DeviceSelector(framework.GPU, gpu0),
				framework.DeviceSelector(framework.GPU, gpu1))))
			g.Expect(v1alpha1.QuarantineHolds(incident.Status.Conditions)).To(BeTrue())
			g.Expect(v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionDrained)).To(
				Equal(v1alpha1.ReasonInProgress))
			g.Expect(incident.Status.Drain.StartTime.Time).To(BeTemporally("==", start))
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonCancelsEveryEventOfTheSession: manual uncordon cancels both events
	// NVSentinel cancels both events. Here the quarantine stage cordons the node again, and the quarantine of both
	// failures holds.
	It("cordons the node again, and holds the quarantine of both failures, when someone uncordons it",
		func(ctx SpecContext) {
			Expect(f.Cordon(ctx, node, false)).To(Succeed())

			waitForCordon(ctx, node, true)

			Consistently(ctx, func(g Gomega) {
				n, err := f.GetNode(ctx, node)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(n.Spec.Unschedulable).To(BeTrue())

				incident, err := f.GetIncident(ctx, node)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(incident.Spec.Incidents).To(ConsistOf(openFailure(v1alpha1.IncidentTypeNodeFailed,
					framework.DeviceSelector(framework.GPU, gpu0),
					framework.DeviceSelector(framework.GPU, gpu1))))
				g.Expect(v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
					Equal(v1alpha1.ReasonSucceeded))
				g.Expect(v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionDrained)).To(
					Equal(v1alpha1.ReasonInProgress))
			}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
		})
})

// NVSentinel: fault_management_test.go: TestManualUncordonWithFaultRemediation
var _ = Describe("A node that someone uncordons during its remediation", Ordered, func() {
	var (
		node, namespace string
		request         string
		pods            []string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		request = framework.RemediationRequestName(node, 1)
		namespace = f.CreateNamespace(ctx, immediatePrefix, nil)
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonWithFaultRemediation: create pods and trigger quarantine
	It("cordons the node for a failure that a reboot recovers", func(ctx SpecContext) {
		pods = f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		waitForCordon(ctx, node, true)
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonWithFaultRemediation: verify fault remediation creates CR
	// NVSentinel waits until janitor completes the RebootNode. The prototype has no janitor. The test accepts the
	// RemediationRequest, as a remediation plugin that reboots the node, and does not complete it.
	It("evicts the pods, requests the reboot of the node, and records the remediation in progress",
		func(ctx SpecContext) {
			f.WaitForPodsDeleted(ctx, namespace, pods)
			f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(f.WaitForRemediationRequest(ctx, request).Spec.RecoveryAction).To(Equal(reboot))

			Expect(f.SetRemediationRequestConditions(ctx, request, metav1.Condition{
				Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionTrue, Reason: "Accepted",
				Message: "Rebooting the node",
			})).To(Succeed())

			f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
			Expect(getIncident(ctx, node).Status.Remediation).To(HaveField("Request", request))
		})

	// NVSentinel: fault_management_test.go: TestManualUncordonWithFaultRemediation: manually uncordon the node
	It("lets the operator uncordon the node", func(ctx SpecContext) {
		Expect(f.Cordon(ctx, node, false)).To(Succeed())
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonWithFaultRemediation: verify FR clears remediation state annotation
	// fault-remediation clears its state at the cancel. Here the quarantine stage cordons the node again, and the
	// remediation goes on until the plugin reports its end.
	It("cordons the node again, and follows the RemediationRequest until it ends", func(ctx SpecContext) {
		waitForCordon(ctx, node, true)
		Expect(conditionReason(ctx, node, v1alpha1.ConditionQuarantined)).To(Equal(v1alpha1.ReasonSucceeded))

		Consistently(ctx, func() string {
			return conditionReason(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Equal(v1alpha1.ReasonInProgress))

		Expect(f.CompleteRemediationRequest(ctx, request, true, "The node rebooted")).To(Succeed())

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(f.Client.Get(ctx, types.NamespacedName{Name: request}, &v1alpha1.RemediationRequest{})).To(Succeed())
	})
})

// The deletion of an Incident lifts its quarantine, also during a remediation. The garbage collector deletes the
// RemediationRequest with the Incident, and no stage creates it again.
var _ = Describe("A node whose Incident someone deletes during its remediation", Ordered, func() {
	var (
		node, namespace string
		request         string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		request = framework.RemediationRequestName(node, 1)
		namespace = f.CreateNamespace(ctx, immediatePrefix, nil)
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

	It("lifts the quarantine when someone deletes the Incident, and the Incident and its request go",
		func(ctx SpecContext) {
			incident := getIncident(ctx, node)
			Expect(v1alpha1.IncidentResolved(&incident.Spec)).To(BeFalse())

			Expect(f.DeleteAndWait(ctx, incident)).To(Succeed())

			n, err := f.GetNode(ctx, node)
			Expect(err).NotTo(HaveOccurred())
			Expect(n.Spec.Unschedulable).To(BeFalse())

			Expect(f.WaitForGone(ctx, &v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})).
				To(Succeed())
		})

	It("creates no new RemediationRequest", func(ctx SpecContext) {
		consistentlyNoRemediationRequest(ctx, node, framework.NeverTimeout)
	})
})

// NVSentinel: fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed
var _ = Describe("A node whose later failure ends while its first failure stays open", Ordered, func() {
	var (
		node    string
		request string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		request = framework.RemediationRequestName(node, 1)
	})

	// NVSentinel: fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed: supported failure on GPU0 remediates
	It("remediates the failure of GPU 0 with a reboot", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		waitForCordon(ctx, node, true)

		f.WaitForRemediationRequest(ctx, request)
		Expect(f.CompleteRemediationRequest(ctx, request, true, "The node rebooted")).To(Succeed())

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})

	// NVSentinel: fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed: unsupported failure on GPU1 drives remediation-failed
	// NVSentinel remediates each event, so the unsupported action of GPU 1 fails the remediation. The prototype
	// decides the remediation of an Incident once: a remediation that ended is final, and a later failure gets no
	// RemediationRequest (see RemediationStatus).
	It("keeps the remediation that succeeded at a later failure of GPU 1", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu1, contactSupport).WithReason(xid80))

		Expect(getIncident(ctx, node).Spec.Incidents).To(ConsistOf(openFailure(v1alpha1.IncidentTypeNodeFailed,
			framework.DeviceSelector(framework.GPU, gpu0),
			framework.DeviceSelector(framework.GPU, gpu1))))

		Consistently(ctx, func(g Gomega) {
			g.Expect(conditionReason(ctx, node, v1alpha1.ConditionRemediated)).To(Equal(v1alpha1.ReasonSucceeded))
			g.Expect(remediationRequestsOfNode(ctx, node)).To(ConsistOf(request))
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
	})

	// NVSentinel: fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed: recovering GPU1 recomputes label off remediation-failed
	It("keeps the quarantine and the remediation that succeeded after the end of the failure of GPU 1",
		func(ctx SpecContext) {
			f.Report(ctx, gpuFailure(node, gpu1, contactSupport).WithReason(xid80).Resolved())

			Expect(getIncident(ctx, node).Spec.Incidents).To(ConsistOf(openFailure(v1alpha1.IncidentTypeNodeFailed,
				framework.DeviceSelector(framework.GPU, gpu0))))

			Consistently(ctx, func(g Gomega) {
				n, err := f.GetNode(ctx, node)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(n.Spec.Unschedulable).To(BeTrue())

				g.Expect(f.Condition(ctx, node, v1alpha1.ConditionQuarantined)).To(And(Not(BeNil()),
					HaveField("Status", metav1.ConditionTrue)))
				g.Expect(conditionReason(ctx, node, v1alpha1.ConditionRemediated)).To(Equal(v1alpha1.ReasonSucceeded))
			}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
		})
})
