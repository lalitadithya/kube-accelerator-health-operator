//go:build e2e

package pipeline

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The smoke tests run the full pipeline on a real node, with GPU pods that run. They follow the node failure of the
// demo in the README: a remediation plugin performs the RemediationRequest, and the test does the work of the plugin.
// The specs do not port the steps for the audit logs and the log collector: the prototype has neither.

// expectCordonedByRule checks the quarantine of the node by the rule basicMatchQuarantine. It replaces the labels
// cordon-by and cordon-reason of NVSentinel: the condition Quarantined names the rule, and the quarantine section
// records the cordon and the taint.
func expectCordonedByRule(ctx context.Context, node string) {
	GinkgoHelper()

	waitForCordon(ctx, node, true)

	condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded)
	Expect(condition.Message).To(ContainSubstring(v1alpha1.RuleSetName(policyName, basicMatchRule)))

	quarantine := getIncident(ctx, node).Status.Quarantine
	Expect(quarantine).NotTo(BeNil())
	Expect(quarantine.Cordoned).To(BeTrue())
	Expect(quarantine.Taints).To(ConsistOf(And(HaveField("Key", aggregatedNodeHealthTaint.Key),
		HaveField("Effect", aggregatedNodeHealthTaint.Effect))))

	n, err := f.GetNode(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(n.Spec.Taints).To(haveTaint(aggregatedNodeHealthTaint))
}

// expectDrainWaitsThenDeletePods checks that the drain waits for the pods of the mode WaitForCompletion in the
// namespace, and evicts none. Then it deletes the pods, as a workload that completes, and waits for the end of the
// drain.
func expectDrainWaitsThenDeletePods(ctx context.Context, node, namespace string, pods []string) {
	GinkgoHelper()

	condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse,
		v1alpha1.ReasonInProgress)
	Expect(condition.Message).To(ContainSubstring(v1alpha1.RuleSetName(policyName, allModesRule)))

	f.ConsistentlyPodsExist(ctx, namespace, pods)
	Expect(conditionReason(ctx, node, v1alpha1.ConditionDrained)).To(Equal(v1alpha1.ReasonInProgress))

	Expect(f.DeletePods(ctx, namespace, pods)).To(Succeed())
	f.WaitForPodsDeleted(ctx, namespace, pods)

	f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
}

// expectReleased checks the end of the quarantine of the node: no cordon and no taint. It replaces the labels
// uncordon-by, uncordon-reason and uncordon-timestamp of NVSentinel: the condition Quarantined records the release,
// its message and its time. After the release, the TTL controller deletes the Incident. So the check
// reads released: the last version of the Incident in the record of its states.
func expectReleased(ctx context.Context, node string, released *v1alpha1.Incident, message string) {
	GinkgoHelper()

	waitForCordon(ctx, node, false)

	condition := meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionQuarantined)
	Expect(condition).NotTo(BeNil(), "the Incident %s has no condition Quarantined", node)
	Expect(condition.Status).To(Equal(metav1.ConditionFalse))
	Expect(condition.Reason).To(Equal(v1alpha1.ReasonUnquarantined))
	Expect(condition.Message).To(Equal(message))
	Expect(condition.LastTransitionTime.IsZero()).To(BeFalse())
	Expect(released.Status.Quarantine).To(BeNil())

	n, err := f.GetNode(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", aggregatedNodeHealthTaint.Key)))
}

// expectResolved checks that the incident service recorded the end of each failure of the Incident. It replaces the
// node condition GpuXidError of platform-connector, which becomes healthy.
func expectResolved(g Gomega, incident *v1alpha1.Incident) {
	g.Expect(incident).NotTo(BeNil(), "no Incident")
	g.Expect(incident.Spec.Incidents).NotTo(BeEmpty())
	g.Expect(v1alpha1.IncidentResolved(&incident.Spec)).To(BeTrue(), "the failures of the node %s are open",
		incident.Name)
}

// NVSentinel: smoke_test.go: TestFatalHealthEvent
// After the release, the TTL controller deletes the Incident, and the garbage collector deletes its
// requests. The specs after the release read the last version of the Incident from the record of its states.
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

		// The record must last until the last spec. Its DeferCleanup stops it at the end of a spec that starts it.
		// Thus BeforeAll starts it, and not the first spec.
		states = f.RecordStates(ctx, node)
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Can start node label watcher
	It("starts the record of the states of the pipeline", func(ctx SpecContext) {
		// The record runs before the failure. Thus it records each state of the pipeline.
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
	It("requests the reboot of the node, and records its success", func(ctx SpecContext) {
		name := framework.RemediationRequestName(node, 1)
		request := f.WaitForRemediationRequest(ctx, name)
		Expect(request.Spec.RecoveryAction).To(Equal(reboot))
		Expect(request.Spec.ImpactSelector).To(Equal(framework.NodeSelector(node)))

		incident := getIncident(ctx, node)
		Expect(metav1.IsControlledBy(request, incident)).To(BeTrue())

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		Expect(f.CompleteRemediationRequest(ctx, name, true, "The node rebooted")).To(Succeed())

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(getIncident(ctx, node).Status.Remediation).To(And(
			HaveField("RuleSet", v1alpha1.RuleSetName(policyName, failedNodesRule)),
			HaveField("Action", reboot), HaveField("Request", name)))
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Can send healthy event
	It("reports the end of the failure", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu0, reboot).Resolved())
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Node condition becomes healthy
	// The TTL controller can delete the Incident soon after the end of the failure. So the specs read the
	// Incident from the record of its states until the release.
	It("records the end of the failure in the Incident", func(ctx SpecContext) {
		Eventually(ctx, func(g Gomega) {
			expectResolved(g, states.Last())
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: ValidationRequest is created for the node
	// The garbage collector deletes the ValidationRequest with the Incident, a few seconds after its test passes. So
	// the spec looks for the request at a short interval.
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

		Eventually(ctx, func() *v1alpha1.RevalidationStatus {
			return states.Last().Status.Revalidation
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
			HaveField("Request", validation), HaveField("Tests", Equal([]string{dcgmDiagTest}))))
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: ValidationRequest reaches Succeeded
	// The release comes at once after the success, and the garbage collector deletes the ValidationRequest with the
	// Incident. So the spec reads the success in the condition Revalidated of the last version of the Incident.
	It("passes the test on the node", func(ctx SpecContext) {
		released = states.WaitForDeletion(ctx)

		condition := meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionRevalidated)
		Expect(condition).To(And(Not(BeNil()), HaveField("Status", metav1.ConditionTrue),
			HaveField("Reason", v1alpha1.ReasonSucceeded)))
		Expect(condition.Message).To(ContainSubstring(validation))
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Node is uncordoned
	// In NVSentinel, the lifecycle-manager uncordons the node after the validation. Here the quarantine stage releases
	// the node after the revalidation stage records the success of its ValidationRequest (see release.go of the
	// quarantine stage). Then the TTL controller deletes the Incident.
	It("releases the node after the test", func(ctx SpecContext) {
		expectReleased(ctx, node, released, "The failures of the node are resolved, and the node passed its validation")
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

		// The quarantine holds the node after the end of the failure, until the last spec deletes the Incident. The
		// record keeps the last version of the Incident.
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
	// fault-remediation of NVSentinel has a list of the actions that it supports. The prototype has none: it requests
	// each action, and the remediation plugin refuses an action that it does not support.
	It("fails the remediation when the remediation plugin refuses the action", func(ctx SpecContext) {
		name := framework.RemediationRequestName(node, 1)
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
	// The prototype differs on purpose: a remediation that failed gives no validation and no release. The quarantine
	// holds the node until someone deletes the Incident, and the deletion lifts the quarantine.
	It("holds the node with no test, and releases it when someone deletes the Incident", func(ctx SpecContext) {
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRevalidated, metav1.ConditionFalse, v1alpha1.ReasonFailed)
		held := f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded)
		Expect(held.Message).To(Equal("The node did not pass its validation (Revalidated is Failed): the quarantine " +
			"holds until someone deletes the Incident"))
		Expect(f.ValidationRequestsOfNode(ctx, node)).To(BeEmpty())
		waitForCordon(ctx, node, true)

		Expect(f.DeleteAndWait(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}})).To(Succeed())

		released := states.WaitForDeletion(ctx)
		expectReleased(ctx, node, released, "The Incident is deleted: the stage lifted the quarantine")
		expectResolved(Default, released)
	})
})

// NVSentinel: smoke_test.go: TestFatalUnsupportedHealthEvent
// NVSentinel runs its smoke tests one after the other on one real node. So TestFatalUnsupportedHealthEvent is a
// second session of the node of TestFatalHealthEvent. After the release, the TTL controller deletes the
// Incident, and the garbage collector deletes its requests. So a second failure of the node gets a new Incident, and
// each stage acts again, as NVSentinel does in a new session. The requests of the new Incident have the names of the
// earlier requests, <node>-a1.
var _ = Describe("A real node that fails again after its release", func() {
	It("drains, remediates and validates the node again for a second failure", func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, smokePolicies()...)

		node := f.SelectNode(ctx, framework.Real)
		namespace := f.CreateNamespace(ctx, immediatePrefix, nil)
		states := f.RecordStates(ctx, node)
		name := framework.RemediationRequestName(node, 1)
		passed := "The failures of the node are resolved, and the node passed its validation"

		By("the first failure: the pipeline drains, remediates, validates and releases the node")

		pods := f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		f.WaitForPodsDeleted(ctx, namespace, pods)

		first := f.WaitForRemediationRequest(ctx, name)
		Expect(f.CompleteRemediationRequest(ctx, name, true, "The node rebooted")).To(Succeed())

		f.Report(ctx, gpuFailure(node, gpu0, reboot).Resolved())
		earlier := states.WaitForDeletion(ctx)
		expectReleased(ctx, node, earlier, passed)

		By("the TTL controller deleted the Incident, and the garbage collector deletes its requests")

		Expect(f.WaitForGone(ctx, &v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: name}})).
			To(Succeed())
		Expect(f.WaitForGone(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: name}})).
			To(Succeed())

		By("the second failure: a new Incident, and the pipeline acts again, also on a pod that started after the " +
			"release")

		pods = f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu1, reboot))
		expectCordonedByRule(ctx, node)
		Expect(getIncident(ctx, node).UID).NotTo(Equal(earlier.UID))
		f.WaitForPodsDeleted(ctx, namespace, pods)

		second := f.WaitForRemediationRequest(ctx, name)
		Expect(second.UID).NotTo(Equal(first.UID))
		Expect(f.CompleteRemediationRequest(ctx, name, true, "The node rebooted")).To(Succeed())
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		f.Report(ctx, gpuFailure(node, gpu1, reboot).Resolved())

		released := states.WaitForDeletion(ctx)
		Expect(released.UID).NotTo(Equal(earlier.UID))
		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionRevalidated)).To(
			Equal(v1alpha1.ReasonSucceeded))
		expectReleased(ctx, node, released, passed)
	})
})
