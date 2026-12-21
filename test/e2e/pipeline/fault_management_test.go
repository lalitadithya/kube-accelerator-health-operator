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

// xid80 is the reason of the second failure of TestPartialRecoveryClearsStaleRemediationFailed: XID 80 of NVSentinel.
const xid80 = "Xid80"

// NVSentinel: fault_management_test.go: TestNodeDeletedDuringDrain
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
	It("records the start of the timeout", func(ctx SpecContext) {
		start = drainStart(ctx, node)
	})

	// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain: send healthy event before deleteAfterTimeout expires
	It("reports the end of the failure before the timeout", func(ctx SpecContext) {
		Expect(time.Now()).To(BeTemporally("<", start.Add(deleteAfterTimeout)))

		f.Report(ctx, gpuFailure(node, gpu0, reboot).Resolved())
	})

	// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain: pods remain after drain abort
	It("stops the drain at the release, and keeps the pods after the timeout", func(ctx SpecContext) {
		consistentlyPodsRunning(ctx, namespace, pods, pastTimeout(start))
	})

	// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain: node gets uncordoned after healthy event
	It("skips the remediation and the validation, then releases the node, and deletes the Incident",
		func(ctx SpecContext) {
			released = states.WaitForDeletion(ctx)
			waitForCordon(ctx, node, false)

			Expect(meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(BeNil(),
				"no remediation ran, so the quarantine lifts at once")
			Expect(released.Status.Remediation).To(BeNil(), "no remediation")
			Expect(meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionQuarantined)).To(And(
				HaveField("Reason", v1alpha1.ReasonUnquarantined), HaveField("Message", "Unquarantined")))
			Expect(remediationRequestsOfNode(ctx, node)).To(BeEmpty())
		})

	// NVSentinel: fault_management_test.go: TestNodeRecoveryDuringDrain: drain label cleared after recovery
	It("records no end of the drain, because the drain stopped at the release", func(ctx SpecContext) {
		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionDrained)).To(
			Equal(v1alpha1.ReasonInProgress))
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
	It("records the start of the timeout", func(ctx SpecContext) {
		start = drainStart(ctx, node)
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: manually uncordon the node
	It("lets the operator uncordon the node", func(ctx SpecContext) {
		Expect(f.Cordon(ctx, node, false)).To(Succeed())
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: verify FQ detects manual uncordon and sets annotation
	It("cordons the node again, and keeps the quarantine", func(ctx SpecContext) {
		waitForCordon(ctx, node, true)

		incident := getIncident(ctx, node)
		Expect(v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
			Equal(v1alpha1.ReasonSucceeded))
		Expect(incident.Status.Quarantine).To(Equal(quarantine))
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: verify ND stops draining (label removed)
	It("goes on with the drain", func(ctx SpecContext) {
		Consistently(ctx, func() string {
			return conditionReason(ctx, node, v1alpha1.ConditionDrained)
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Equal(v1alpha1.ReasonInProgress))
		Expect(drainStart(ctx, node)).To(BeTemporally("==", start))
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: verify pods survive past deleteAfterTimeout deadline
	It("deletes the pods after the timeout, and completes the drain", func(ctx SpecContext) {
		f.WaitForPodsDeleted(ctx, namespace, pods)
		Expect(time.Now()).To(BeTemporally(">=", start.Add(deleteAfterTimeout)))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonPropagation: verify FR never created CR for cancelled drain
	It("requests the reboot of the node", func(ctx SpecContext) {
		name := framework.RemediationRequestName(node, framework.NodeSelector(node), reboot)
		Expect(f.WaitForRemediationRequest(ctx, name).Spec.RecoveryAction).To(Equal(reboot))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
	})
})

// Both GPU faults reboot the node first, with the same reason, so the Incident has one impact of the node.
// NVSentinel: fault_management_test.go: TestManualUncordonCancelsEveryEventOfTheSession
var _ = Describe("A node with two failed GPUs that someone uncordons", Ordered, func() {
	var node, namespace string

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		namespace = f.CreateNamespace(ctx, deleteTimeoutPrefix, nil)
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonCancelsEveryEventOfTheSession: two events on different GPUs form one session
	It("quarantines and drains the node once for the failures of two GPUs", func(ctx SpecContext) {
		pods := f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		start := drainStart(ctx, node)

		f.Report(ctx, gpuFailure(node, gpu1, reboot))

		Consistently(ctx, func(g Gomega) {
			incident, err := f.GetIncident(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(incident.Spec.Incidents).To(ConsistOf(nodeFailure(node,
				nodeImpact(framework.DefaultReason, false))))
			g.Expect(meta.IsStatusConditionTrue(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(BeTrue())
			g.Expect(v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionDrained)).To(
				Equal(v1alpha1.ReasonInProgress))
			g.Expect(incident.CreationTimestamp.Time).To(BeTemporally("==", start))
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonCancelsEveryEventOfTheSession: manual uncordon cancels both events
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
				g.Expect(incident.Spec.Incidents).To(ConsistOf(nodeFailure(node,
					nodeImpact(framework.DefaultReason, false))))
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
		request = framework.RemediationRequestName(node, framework.NodeSelector(node), reboot)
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
			Expect(getIncident(ctx, node).Status.Remediation).To(HaveField("Plan", Not(BeNil())))
		})

	// NVSentinel: fault_management_test.go: TestManualUncordonWithFaultRemediation: manually uncordon the node
	It("lets the operator uncordon the node", func(ctx SpecContext) {
		Expect(f.Cordon(ctx, node, false)).To(Succeed())
	})

	// NVSentinel: fault_management_test.go: TestManualUncordonWithFaultRemediation: verify FR clears remediation state annotation
	It("cordons the node again, and follows the RemediationRequest until it ends", func(ctx SpecContext) {
		waitForCordon(ctx, node, true)
		Expect(conditionReason(ctx, node, v1alpha1.ConditionQuarantined)).To(Equal(v1alpha1.ReasonSucceeded))

		Consistently(ctx, func() string {
			return conditionReason(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Equal(v1alpha1.ReasonInProgress))

		Expect(f.CompleteRemediationRequest(ctx, request, true, "The node rebooted")).To(Succeed())

		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
			HavePrefix("Step 2")), "the remediation waits for the failure to resolve")
		Expect(f.Client.Get(ctx, types.NamespacedName{Name: request}, &v1alpha1.RemediationRequest{})).To(Succeed())
	})
})

var _ = Describe("A node whose Incident someone deletes during its remediation", Ordered, func() {
	var (
		node, namespace string
		request         string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		request = framework.RemediationRequestName(node, framework.NodeSelector(node), reboot)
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

	It("creates no new RemediationRequest", func(ctx SpecContext) {
		consistentlyNoRemediationRequest(ctx, node, framework.NeverTimeout)
	})
})

// The chart sets no priority list of the actions, so the merged ladder of the node has CONTACT_SUPPORT before REBOOT.
// NVSentinel: fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed
var _ = Describe("A node whose later failure ends while its first failure stays open", Ordered, func() {
	var (
		node           string
		rebootRequest  string
		supportRequest string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		rebootRequest = framework.RemediationRequestName(node, framework.NodeSelector(node), reboot)
		supportRequest = framework.RemediationRequestName(node, framework.NodeSelector(node), contactSupport)
	})

	// NVSentinel: fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed: supported failure on GPU0 remediates
	It("reboots the node for the failure of GPU 0, and waits for the end of the failure", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		waitForCordon(ctx, node, true)

		Expect(f.WaitForRemediationRequest(ctx, rebootRequest).Spec.ImpactSelector).To(
			Equal(framework.NodeSelector(node)))
		Expect(f.CompleteRemediationRequest(ctx, rebootRequest, true, "The node rebooted")).To(Succeed())

		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
			HavePrefix("Step 2")), "the remediation waits for the failure to resolve")
	})

	// NVSentinel: fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed: unsupported failure on GPU1 drives remediation-failed
	It("restarts the remediation for the new action of a later failure of GPU 1, and fails when no plugin supports it",
		func(ctx SpecContext) {
			f.Report(ctx, gpuFailure(node, gpu1, contactSupport).WithReason(xid80))

			Expect(getIncident(ctx, node).Spec.Incidents).To(ConsistOf(nodeFailure(node,
				nodeImpact(framework.DefaultReason, false), nodeImpact(xid80, false))))

			Expect(f.WaitForGone(ctx, &v1alpha1.RemediationRequest{
				ObjectMeta: metav1.ObjectMeta{Name: rebootRequest}})).To(Succeed())
			Expect(f.WaitForRemediationRequest(ctx, supportRequest).Spec.RecoveryAction).To(Equal(contactSupport))

			Expect(f.SetRemediationRequestConditions(ctx, supportRequest, metav1.Condition{
				Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionFalse, Reason: "Unsupported",
				Message: "No remediation plugin performs " + contactSupport,
			})).To(Succeed())

			Eventually(ctx, func() *metav1.Condition {
				return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(
				HaveField("Reason", v1alpha1.ReasonFailed), HaveField("Message", "The RemediationRequest "+
					supportRequest+" was refused: No remediation plugin performs "+contactSupport)))

			Expect(getIncident(ctx, node).Status.Remediation).To(And(
				HaveField("Plan.Type", v1alpha1.IncidentTypeNodeFailed),
				HaveField("Plan.Targets", ConsistOf(v1alpha1.RemediationTarget{
					Entity: framework.NodeSelector(node),
					Ladder: []v1alpha1.RecoveryStep{
						{Scope: v1alpha1.ScopeNode, Action: contactSupport},
						{Scope: v1alpha1.ScopeNode, Action: reboot},
					},
				}))))
		})

	// NVSentinel: fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed: recovering GPU1 recomputes label off remediation-failed
	It("keeps the quarantine and the failed remediation after the end of the failure of GPU 1, with the same plan",
		func(ctx SpecContext) {
			f.Report(ctx, gpuFailure(node, gpu1, contactSupport).WithReason(xid80).Resolved())

			Eventually(ctx, func(g Gomega) {
				incident, err := f.GetIncident(ctx, node)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(incident.Spec.Incidents).To(ConsistOf(nodeFailure(node,
					nodeImpact(framework.DefaultReason, false), nodeImpact(xid80, true))))
				g.Expect(incident.Status.Remediation).To(HaveField("ObservedGeneration", incident.Generation),
					"the remediation plans the generation of the end of the failure of GPU 1")
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

			Consistently(ctx, func(g Gomega) {
				n, err := f.GetNode(ctx, node)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(n.Spec.Unschedulable).To(BeTrue())

				g.Expect(f.Condition(ctx, node, v1alpha1.ConditionQuarantined)).To(And(Not(BeNil()),
					HaveField("Status", metav1.ConditionTrue)))
				g.Expect(conditionReason(ctx, node, v1alpha1.ConditionRemediated)).To(Equal(v1alpha1.ReasonFailed))
				g.Expect(remediationRequestsOfNode(ctx, node)).To(ConsistOf(supportRequest))
			}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
		})
})
