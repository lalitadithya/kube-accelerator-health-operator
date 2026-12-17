//go:build e2e

package pipeline

import (
	"context"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The smoke tests run the full pipeline on a real node, with GPU pods that run. They follow the node failure of the
// demo in the README: a remediation plugin performs the RemediationRequest, and the test does the work of the plugin.
// The specs do not port the steps for the audit logs and the log collector: the prototype has neither.

// expectCordonedByRule checks the quarantine of the node by the rule of basicMatchPolicy. It replaces the labels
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
// its message and its time.
func expectReleased(ctx context.Context, node, message string) {
	GinkgoHelper()

	waitForCordon(ctx, node, false)

	condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
		v1alpha1.ReasonUnquarantined)
	Expect(condition.Message).To(Equal(message))
	Expect(condition.LastTransitionTime.IsZero()).To(BeFalse())
	Expect(getIncident(ctx, node).Status.Quarantine).To(BeNil())

	n, err := f.GetNode(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", aggregatedNodeHealthTaint.Key)))
}

// expectResolved checks that the router recorded the end of each failure of the node. It replaces the node condition
// GpuXidError of platform-connector, which becomes healthy.
func expectResolved(ctx context.Context, node string) {
	GinkgoHelper()

	incident := getIncident(ctx, node)
	Expect(incident.Spec.Incidents).NotTo(BeEmpty())
	Expect(v1alpha1.IncidentResolved(&incident.Spec)).To(BeTrue(), "the failures of the node %s are open", node)
}

// NVSentinel: smoke_test.go: TestFatalHealthEvent
var _ = Describe("A fatal failure of a GPU of a real node", Ordered, func() {
	var (
		node       string
		namespace  string
		pods       []string
		states     *framework.StateRecorder
		validation string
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
	It("records the end of the failure in the Incident", func(ctx SpecContext) {
		expectResolved(ctx, node)
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: ValidationRequest is created for the node
	It("creates the ValidationRequest of the node with the test of the reboot", func(ctx SpecContext) {
		var requests []v1alpha1.ValidationRequest

		Eventually(ctx, func() ([]v1alpha1.ValidationRequest, error) {
			var err error
			requests, err = f.ValidationRequestsOfNode(ctx, node)

			return requests, err
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveLen(1))

		request := requests[0]
		validation = request.Name
		Expect(request.Spec.Tests).To(Equal([]string{dcgmDiagTest}))
		Expect(request.Spec.Trigger).To(Equal(v1alpha1.ValidationTriggerRevalidation))
		Expect(metav1.IsControlledBy(&request, getIncident(ctx, node))).To(BeTrue())

		Eventually(ctx, func() *v1alpha1.RevalidationStatus {
			return getIncident(ctx, node).Status.Revalidation
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
			HaveField("Request", validation), HaveField("Tests", Equal([]string{dcgmDiagTest}))))
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: ValidationRequest reaches Succeeded
	It("passes the test on the node", func(ctx SpecContext) {
		Eventually(ctx, func() (v1alpha1.ValidationPhase, error) {
			request := &v1alpha1.ValidationRequest{}
			err := f.Client.Get(ctx, types.NamespacedName{Name: validation}, request)

			return request.Status.Phase, err
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(
			Equal(v1alpha1.ValidationPhaseSucceeded))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRevalidated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Node is uncordoned
	// In NVSentinel, the lifecycle-manager uncordons the node after the validation. Here the quarantine stage releases
	// the node after the revalidation stage records the success of its ValidationRequest (see release.go of the
	// quarantine stage).
	It("releases the node after the test", func(ctx SpecContext) {
		expectReleased(ctx, node, "The failures of the node are resolved, and the node passed its validation")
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
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, smokePolicies()...)

		node = f.SelectNode(ctx, framework.Real)

		namespace = f.CreateNamespace(ctx, allowCompletionPrefix, nil)
		pods = f.CreateGPUPods(ctx, namespace, node, gpusPerNode, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)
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
	It("releases the node with no test", func(ctx SpecContext) {
		expectReleased(ctx, node, "The failures of the node are resolved, and the node gets no validation")
		expectResolved(ctx, node)

		Expect(conditionReason(ctx, node, v1alpha1.ConditionRevalidated)).To(Equal(v1alpha1.ReasonStopped))
		Expect(f.ValidationRequestsOfNode(ctx, node)).To(BeEmpty())
	})
})

// NVSentinel: smoke_test.go: TestFatalUnsupportedHealthEvent
// NVSentinel runs its smoke tests one after the other on one real node. So TestFatalUnsupportedHealthEvent is a
// second session of the node of TestFatalHealthEvent. The prototype deletes no Incident, so a second failure of a node
// joins the Incident of the first failure. The cleanup of the framework deletes the Incident, so the specs above start
// with no Incident. This spec runs both failures on one Incident.
var _ = Describe("A real node that fails again after its release", func() {
	// BUG: a failure after the release quarantines the node again, but no other stage acts again. Step 1 of the drain
	// stage stops at the condition Drained Succeeded of the first quarantine (pkg/drainer/controller/preconditions.go),
	// so the new pod stays. Step 2 of the remediation stage keeps Remediated Succeeded
	// (pkg/remediation/controller/remediate.go), and step 1 of the revalidation stage stops at Revalidated Succeeded
	// (pkg/revalidation/controller/preconditions.go). The quarantine stage then releases the node with the condition
	// Revalidated of the first failure.
	//
	// NVSentinel drains, remediates and validates each session (ADR-067). The pending unit specs "drains the node again
	// when a later failure quarantines it after the release" (pkg/drainer/controller/preconditions_test.go) and "does not
	// count the drain of an earlier quarantine of the Incident" (pkg/remediation/controller/remediate_test.go) have the
	// same cause. A fix: a stage decides again when its condition is older than the last change of Quarantined to True. A
	// new request then needs a new name, because stage.RequestName gives each request of the Incident the name <node>-a1.
	PIt("drains, remediates and validates the node again for a second failure", func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, smokePolicies()...)

		node := f.SelectNode(ctx, framework.Real)
		namespace := f.CreateNamespace(ctx, immediatePrefix, nil)

		By("the first failure: the pipeline drains, remediates, validates and releases the node")

		pods := f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		f.WaitForPodsDeleted(ctx, namespace, pods)

		first := framework.RemediationRequestName(node, 1)
		f.WaitForRemediationRequest(ctx, first)
		Expect(f.CompleteRemediationRequest(ctx, first, true, "The node rebooted")).To(Succeed())

		f.Report(ctx, gpuFailure(node, gpu0, reboot).Resolved())
		expectReleased(ctx, node, "The failures of the node are resolved, and the node passed its validation")

		By("the second failure: the pipeline acts again, also on a pod that started after the release")

		pods = f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu1, reboot))
		expectCordonedByRule(ctx, node)
		f.WaitForPodsDeleted(ctx, namespace, pods)

		var second string

		Eventually(ctx, func() ([]string, error) {
			names, err := remediationRequestsOfNode(ctx, node)
			names = slices.DeleteFunc(names, func(name string) bool { return name == first })
			if len(names) == 1 {
				second = names[0]
			}

			return names, err
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveLen(1))

		Expect(f.CompleteRemediationRequest(ctx, second, true, "The node rebooted")).To(Succeed())
		Eventually(ctx, func() *v1alpha1.RemediationStatus {
			return getIncident(ctx, node).Status.Remediation
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Request", second))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		f.Report(ctx, gpuFailure(node, gpu1, reboot).Resolved())

		Eventually(ctx, func() ([]v1alpha1.ValidationPhase, error) {
			requests, err := f.ValidationRequestsOfNode(ctx, node)

			phases := make([]v1alpha1.ValidationPhase, 0, len(requests))
			for _, request := range requests {
				phases = append(phases, request.Status.Phase)
			}

			return phases, err
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Equal([]v1alpha1.ValidationPhase{
			v1alpha1.ValidationPhaseSucceeded, v1alpha1.ValidationPhaseSucceeded,
		}))

		expectReleased(ctx, node, "The failures of the node are resolved, and the node passed its validation")
	})
})
