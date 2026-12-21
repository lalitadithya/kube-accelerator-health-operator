//go:build e2e

package pipeline

import (
	"context"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// expectCordonedByRule checks the cordon and the taint of basicMatchQuarantine on the node, and their plan.
func expectCordonedByRule(ctx context.Context, node string) {
	GinkgoHelper()

	waitForCordon(ctx, node, true)

	condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded)
	Expect(condition.Message).To(Equal("Quarantined"))

	quarantine := getIncident(ctx, node).Status.Quarantine
	Expect(quarantine).NotTo(BeNil())
	Expect(quarantine.Plan).To(And(HaveField("Operation", v1alpha1.QuarantineOperationQuarantine),
		HaveField("Cordon", Not(BeNil())), HaveField("Taints", ConsistOf(And(
			HaveField("Key", aggregatedNodeHealthTaint.Key), HaveField("Effect", aggregatedNodeHealthTaint.Effect))))))

	n, err := f.GetNode(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(n.Spec.Taints).To(haveTaint(aggregatedNodeHealthTaint))
}

// expectDrainWaitsThenDeletePods checks that the drain waits for the pods, then deletes them and waits for the drain.
func expectDrainWaitsThenDeletePods(ctx context.Context, node, namespace string, pods []string) {
	GinkgoHelper()

	condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse,
		v1alpha1.ReasonInProgress)
	Expect(condition.Message).To(Equal("Draining the node"))

	f.ConsistentlyPodsExist(ctx, namespace, pods)
	Expect(conditionReason(ctx, node, v1alpha1.ConditionDrained)).To(Equal(v1alpha1.ReasonInProgress))

	Expect(f.DeletePods(ctx, namespace, pods)).To(Succeed())
	f.WaitForPodsDeleted(ctx, namespace, pods)

	f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
}

// expectReleased checks that the node has no cordon and no taint, and that released records the release.
func expectReleased(ctx context.Context, node string, released *v1alpha1.Incident) {
	GinkgoHelper()

	waitForCordon(ctx, node, false)

	condition := meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionQuarantined)
	Expect(condition).NotTo(BeNil(), "the Incident %s has no condition Quarantined", node)
	Expect(condition.Status).To(Equal(metav1.ConditionFalse))
	Expect(condition.Reason).To(Equal(v1alpha1.ReasonUnquarantined))
	Expect(condition.Message).To(Equal("Unquarantined"))
	Expect(condition.LastTransitionTime.IsZero()).To(BeFalse())
	Expect(released.Status.Quarantine.Plan).To(HaveField("Operation", v1alpha1.QuarantineOperationUnquarantine))

	n, err := f.GetNode(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", aggregatedNodeHealthTaint.Key)))
}

// expectResolved checks that the incident service recorded the end of each failure of the Incident.
func expectResolved(g Gomega, incident *v1alpha1.Incident) {
	g.Expect(incident).NotTo(BeNil(), "no Incident")
	g.Expect(incident.Spec.Incidents).NotTo(BeEmpty())
	g.Expect(v1alpha1.IncidentResolved(&incident.Spec)).To(BeTrue(), "the failures of the node %s are open",
		incident.Name)
}

// NVSentinel: smoke_test.go: TestFatalHealthEvent
var _ = Describe("A fatal failure of a GPU of a real node", Ordered, func() {
	var (
		node       string
		namespace  string
		pods       []string
		states     *framework.StateRecorder
		validation string
		released   *v1alpha1.Incident
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, smokePolicies()...)

		node = f.SelectNode(ctx, framework.Real)

		namespace = f.CreateNamespace(ctx, allowCompletionPrefix, nil)
		pods = f.CreateGPUPods(ctx, namespace, node, gpusPerNode, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		states = f.RecordStates(ctx, node)
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Can start node label watcher
	It("starts the record of the states of the pipeline", func(ctx SpecContext) {
		Expect(states.States()).To(BeEmpty(), "the node %s has a state before its failure", node)
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Can send fatal health event
	It("reports the failure of a GPU that a reboot of the node recovers", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu0, reboot))
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Node is cordoned
	It("cordons and taints the node", func(ctx SpecContext) {
		expectCordonedByRule(ctx, node)

		Expect(getIncident(ctx, node).Spec.Incidents).To(ConsistOf(openFailure(v1alpha1.IncidentTypeNodeFailed,
			framework.DeviceSelector(framework.GPU, gpu0))))
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Drain label is set and pods are not evicted, delete the pod to move the process forward
	It("waits for the GPU pods to complete, and drains the node after their end", func(ctx SpecContext) {
		expectDrainWaitsThenDeletePods(ctx, node, namespace, pods)
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: RebootNode CR is created and completes
	It("requests the reboot of the node, and waits after its success", func(ctx SpecContext) {
		name := framework.RemediationRequestName(node, framework.DeviceSelector(framework.GPU, gpu0), reboot)
		request := f.WaitForRemediationRequest(ctx, name)
		Expect(request.Spec.RecoveryAction).To(Equal(reboot))
		Expect(request.Spec.ImpactSelector).To(Equal(framework.NodeSelector(node)))

		incident := getIncident(ctx, node)
		Expect(metav1.IsControlledBy(request, incident)).To(BeTrue())

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		Expect(f.CompleteRemediationRequest(ctx, name, true, "The node rebooted")).To(Succeed())

		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
			HavePrefix("Step 2")), "the remediation waits for the failure to resolve")
		Expect(getIncident(ctx, node).Status.Remediation).To(HaveField("Plan", Not(BeNil())))
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Can send healthy event
	It("reports the end of the failure", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu0, reboot).Resolved())
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Node condition becomes healthy
	It("records the end of the failure in the Incident", func(ctx SpecContext) {
		Eventually(ctx, func(g Gomega) {
			expectResolved(g, states.Last())
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: ValidationRequest is created for the node
	It("creates the ValidationRequest of the node with the test of the reboot", func(ctx SpecContext) {
		var requests []v1alpha1.ValidationRequest

		Eventually(ctx, func() ([]v1alpha1.ValidationRequest, error) {
			var err error
			requests, err = f.ValidationRequestsOfNode(ctx, node)

			return requests, err
		}).WithTimeout(framework.Timeout).WithPolling(100 * time.Millisecond).Should(HaveLen(1))

		request := requests[0]
		validation = request.Name
		Expect(request.Spec.Tests).To(Equal([]string{dcgmDiagTest}))
		Expect(request.Spec.Trigger).To(Equal(v1alpha1.ValidationTriggerRevalidation))
		Expect(metav1.IsControlledBy(&request, states.Last())).To(BeTrue())

		Eventually(ctx, func() *v1alpha1.RemediationStatus {
			return states.Last().Status.Remediation
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
			HaveField("Plan.Tests", Equal([]string{dcgmDiagTest}))))
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: ValidationRequest reaches Succeeded
	It("passes the test on the node", func(ctx SpecContext) {
		released = states.WaitForDeletion(ctx)

		condition := meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionRemediated)
		Expect(condition).To(And(Not(BeNil()), HaveField("Status", metav1.ConditionTrue),
			HaveField("Reason", v1alpha1.ReasonSucceeded)))
		Expect(validation).NotTo(BeEmpty())
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Node is uncordoned
	It("releases the node after the test", func(ctx SpecContext) {
		expectReleased(ctx, node, released)
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Observed NVSentinel expected state label changes
	It("goes through each state of the pipeline in order", func(ctx SpecContext) {
		Expect(states).NotTo(BeNil())

		Eventually(ctx, states.States).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Equal(
			[]string{framework.StateQuarantined, framework.StateDraining, framework.StateDrainSucceeded,
				framework.StateRemediating, framework.StateRemediationSucceeded, framework.StateReleased}))
	})
})

// NVSentinel: smoke_test.go: TestFatalUnsupportedHealthEvent
var _ = Describe("A fatal failure of a GPU of a real node with an action that no plugin supports", Ordered, func() {
	var (
		node, namespace string
		pods            []string
		states          *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, smokePolicies()...)

		node = f.SelectNode(ctx, framework.Real)

		namespace = f.CreateNamespace(ctx, allowCompletionPrefix, nil)
		pods = f.CreateGPUPods(ctx, namespace, node, gpusPerNode, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		states = f.RecordStates(ctx, node)
	})

	// NVSentinel: smoke_test.go: TestFatalUnsupportedHealthEvent: Can send fatal health event
	It("reports the failure of a GPU that only the support can recover", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu0, contactSupport))
	})

	// NVSentinel: smoke_test.go: TestFatalUnsupportedHealthEvent: Node is cordoned
	It("cordons and taints the node", func(ctx SpecContext) {
		expectCordonedByRule(ctx, node)
	})

	// NVSentinel: smoke_test.go: TestFatalUnsupportedHealthEvent: Drain label is set and pods are not evicted, delete the pod to move the process forward
	It("waits for the GPU pods to complete, and drains the node after their end", func(ctx SpecContext) {
		expectDrainWaitsThenDeletePods(ctx, node, namespace, pods)
	})

	// NVSentinel: smoke_test.go: TestFatalUnsupportedHealthEvent: Remediation failed label is set
	It("fails the remediation when the remediation plugin refuses the action", func(ctx SpecContext) {
		name := framework.RemediationRequestName(node, framework.DeviceSelector(framework.GPU, gpu0), contactSupport)
		request := f.WaitForRemediationRequest(ctx, name)
		Expect(request.Spec.RecoveryAction).To(Equal(contactSupport))

		Expect(f.SetRemediationRequestConditions(ctx, name, metav1.Condition{
			Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionFalse, Reason: "Unsupported",
			Message: "No remediation plugin performs " + contactSupport,
		})).To(Succeed())

		condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse,
			v1alpha1.ReasonFailed)
		Expect(condition.Message).To(Equal("The RemediationRequest " + name + " was refused: No remediation plugin " +
			"performs " + contactSupport))
	})

	// NVSentinel: smoke_test.go: TestFatalUnsupportedHealthEvent: Can send healthy event
	It("reports the end of the failure", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu0, contactSupport).Resolved())
	})

	// NVSentinel: smoke_test.go: TestFatalUnsupportedHealthEvent: Node is uncordoned
	It("holds the node with no test until an operator releases it and deletes the Incident", func(ctx SpecContext) {
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonFailed)
		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionQuarantined)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
			HaveField("Status", metav1.ConditionTrue), HaveField("Reason", v1alpha1.ReasonSucceeded),
			HaveField("Message", "Holding the node: the remediation failed")))
		Expect(f.ValidationRequestsOfNode(ctx, node)).To(BeEmpty())
		waitForCordon(ctx, node, true)

		Expect(f.UpdateNode(ctx, node, func(n *corev1.Node) {
			n.Spec.Unschedulable = false
			n.Spec.Taints = slices.DeleteFunc(n.Spec.Taints, func(taint corev1.Taint) bool {
				return taint.Key == aggregatedNodeHealthTaint.Key
			})
		})).To(Succeed())
		Expect(f.DeleteAndWait(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}})).To(Succeed())

		deleted := states.WaitForDeletion(ctx)
		expectResolved(Default, deleted)
		Expect(v1alpha1.ConditionReason(deleted.Status.Conditions, v1alpha1.ConditionRemediated)).To(
			Equal(v1alpha1.ReasonFailed))

		Consistently(ctx, func(g Gomega) {
			n, err := f.GetNode(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(n.Spec.Unschedulable).To(BeFalse(), "the hold applies nothing again")
			g.Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", aggregatedNodeHealthTaint.Key)))
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
	})
})

// The second session of a node: NVSentinel runs TestFatalUnsupportedHealthEvent after TestFatalHealthEvent on one node.
// NVSentinel: smoke_test.go: TestFatalUnsupportedHealthEvent
var _ = Describe("A real node that fails again after its release", func() {
	It("drains, remediates and validates the node again for a second failure", func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, smokePolicies()...)

		node := f.SelectNode(ctx, framework.Real)
		namespace := f.CreateNamespace(ctx, immediatePrefix, nil)
		states := f.RecordStates(ctx, node)
		name := framework.RemediationRequestName(node, framework.DeviceSelector(framework.GPU, gpu0), reboot)
		validation := framework.ValidationRequestName(node, framework.DeviceSelector(framework.GPU, gpu0))

		By("the first failure: the pipeline drains, remediates, validates and releases the node")

		pods := f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		f.WaitForPodsDeleted(ctx, namespace, pods)

		first := f.WaitForRemediationRequest(ctx, name)
		Expect(f.CompleteRemediationRequest(ctx, name, true, "The node rebooted")).To(Succeed())

		f.Report(ctx, gpuFailure(node, gpu0, reboot).Resolved())
		earlier := states.WaitForDeletion(ctx)
		expectReleased(ctx, node, earlier)

		By("the TTL controller deleted the Incident, and the garbage collector deletes its requests")

		Expect(f.WaitForGone(ctx, &v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: name}})).
			To(Succeed())
		Expect(f.WaitForGone(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: validation}})).
			To(Succeed())

		By("the second failure: a new Incident, and the pipeline acts again, also on a pod that started after the " +
			"release")

		pods = f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu1, reboot))
		expectCordonedByRule(ctx, node)
		Expect(getIncident(ctx, node).UID).NotTo(Equal(earlier.UID))
		f.WaitForPodsDeleted(ctx, namespace, pods)

		secondName := framework.RemediationRequestName(node, framework.DeviceSelector(framework.GPU, gpu1), reboot)
		second := f.WaitForRemediationRequest(ctx, secondName)
		Expect(second.UID).NotTo(Equal(first.UID))
		Expect(f.CompleteRemediationRequest(ctx, secondName, true, "The node rebooted")).To(Succeed())
		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
			HavePrefix("Step 2")), "the remediation waits for the failure to resolve")

		f.Report(ctx, gpuFailure(node, gpu1, reboot).Resolved())

		released := states.WaitForDeletion(ctx)
		Expect(released.UID).NotTo(Equal(earlier.UID))
		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(
			Equal(v1alpha1.ReasonSucceeded))
		expectReleased(ctx, node, released)
	})
})
