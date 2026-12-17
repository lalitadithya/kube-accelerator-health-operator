//go:build e2e

package drainer

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// systemNamespace is the namespace of the system pods of the specs.
const systemNamespace = "kube-system"

// deleteTimeout is the timeout of the pod policy with the mode DeleteAfterTimeout, as deleteAfterTimeoutMinutes in
// nd-all-modes.yaml of NVSentinel.
const deleteTimeout = time.Minute

// NVSentinel: node_drainer_test.go: TestNodeDrainerEvictionModes
var _ = Describe("The drain modes", Ordered, func() {
	// The prefixes of the names of the namespaces of the modes. The pod policies of Evict and DeleteAfterTimeout select
	// their namespaces with the pattern `<prefix>-*`.
	const (
		immediatePrefix       = "e2e-immediate"
		allowCompletionPrefix = "e2e-allowcompletion"
		deleteAfterPrefix     = "e2e-delete-timeout"
	)

	var (
		node                                            string
		immediate, allowCompletion, deleteAfter         string
		systemPods, immediatePods, waitPods, deletePods []string
		finalizerPod                                    string
	)

	BeforeAll(func(ctx SpecContext) {
		immediate = f.CreateNamespace(ctx, immediatePrefix, nil)
		allowCompletion = f.CreateNamespace(ctx, allowCompletionPrefix, nil)
		deleteAfter = f.CreateNamespace(ctx, deleteAfterPrefix, nil)

		// The pod policies replace the configuration of nd-all-modes.yaml. The first pod policy keeps the pods of the
		// system namespaces, as systemNamespaces does. The last pod policy waits for the pods of all the other
		// namespaces, as a userNamespaces entry "*" with the mode AllowCompletion does.
		f.UsePolicies(ctx, policyControllers, quarantinePolicy(nil), drainPolicy(drainRule(
			podPolicy(v1alpha1.DrainModeSkip, "kube-*"),
			podPolicy(v1alpha1.DrainModeEvict, immediatePrefix+"-*"),
			deleteAfterTimeout(deleteTimeout, deleteAfterPrefix+"-*"),
			podPolicy(v1alpha1.DrainModeWaitForCompletion),
		)))

		node = selectNode(ctx, framework.KWOK)

		systemPods = f.CreatePods(ctx, systemNamespace, node, 1, framework.PodOptions{})
		DeferCleanup(func(ctx context.Context) {
			Expect(f.DeletePods(ctx, systemNamespace, systemPods)).To(Succeed())
			f.WaitForPodsDeleted(ctx, systemNamespace, systemPods)
		})

		immediatePods = f.CreatePods(ctx, immediate, node, 1, framework.PodOptions{})
		finalizerPod = f.CreatePods(ctx, immediate, node, 1, framework.PodOptions{
			Finalizers: []string{framework.TestLabelPrefix + "block-deletion"},
		})[0]
		waitPods = f.CreatePods(ctx, allowCompletion, node, 1, framework.PodOptions{})
		deletePods = f.CreatePods(ctx, deleteAfter, node, 1, framework.PodOptions{})

		f.WaitForPodsRunning(ctx, systemNamespace, systemPods)
		f.WaitForPodsRunning(ctx, immediate, append([]string{finalizerPod}, immediatePods...))
		f.WaitForPodsRunning(ctx, allowCompletion, waitPods)
		f.WaitForPodsRunning(ctx, deleteAfter, deletePods)
	})

	// NVSentinel: node_drainer_test.go: TestNodeDrainerEvictionModes: all eviction modes in single drain cycle
	It("moves the pods of each mode in one drain, and keeps the pods of the system namespaces", func(ctx SpecContext) {
		DeferCleanup(func(ctx context.Context) {
			Expect(f.RemovePodFinalizers(ctx, immediate, finalizerPod)).To(Succeed())
		})

		f.Report(ctx, framework.NewIncident(node))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		start := drainOf(ctx, node).StartTime.Time

		By("Evict: the drain evicts the pods at once")
		f.WaitForPodsDeleted(ctx, immediate, immediatePods)

		By("Evict: a pod with a finalizer stays in termination")
		Expect(f.DeletePods(ctx, immediate, []string{finalizerPod})).To(Succeed())
		Eventually(ctx, func(g Gomega) {
			pod, err := f.GetPod(ctx, immediate, finalizerPod)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pod.DeletionTimestamp).NotTo(BeNil())
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
		Consistently(ctx, func() error {
			_, err := f.GetPod(ctx, immediate, finalizerPod)
			return err
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())

		By("Skip and WaitForCompletion: the pods stay")
		consistentlyPodsStay(ctx, framework.NeverTimeout, map[string][]string{
			systemNamespace: systemPods, allowCompletion: waitPods,
		})

		// The check stops 5 seconds before the timeout. A deletion before the check also fails it.
		By("DeleteAfterTimeout: the pods stay until the timeout from the start of the drain")
		if wait := time.Until(start.Add(deleteTimeout - 5*time.Second)); wait > 0 {
			consistentlyPodsStay(ctx, wait, map[string][]string{allowCompletion: waitPods, deleteAfter: deletePods})
		}

		By("DeleteAfterTimeout: the drain deletes the pods after the timeout, and does not wait for WaitForCompletion")
		f.WaitForPodsDeleted(ctx, deleteAfter, deletePods)

		By("WaitForCompletion: the pods still stay, and the drain waits for them")
		expectPodsRunning(ctx, allowCompletion, waitPods...)
		Expect(f.Condition(ctx, node, v1alpha1.ConditionDrained)).To(HaveField("Reason", v1alpha1.ReasonInProgress))

		By("WaitForCompletion: the drain ends after the pods end")
		Expect(f.DeletePods(ctx, allowCompletion, waitPods)).To(Succeed())
		f.WaitForPodsDeleted(ctx, allowCompletion, waitPods)

		// The rule set of the drain replaces the drain method BuiltIn of NVSentinel.
		condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded)
		Expect(condition.Message).To(Equal("Drained the node with the rule set " + drainRuleSet))

		drain := drainOf(ctx, node)
		Expect(drain.RuleSet).To(Equal(drainRuleSet))
		Expect(drain.Devices).To(BeEmpty())
		Expect(drain.StartTime.Time).To(Equal(start))

		f.ConsistentlyPodsExist(ctx, systemNamespace, systemPods)
	})

	// NVSentinel: node_drainer_test.go: TestNodeDrainerEvictionModes: drainer resumes work after restart
	// BUG: ResetNodeAndTriggerDrain of NVSentinel resolves the failures, and reports a new failure after the release.
	// The quarantine stage quarantines the Incident again. But step 1 of the drain stage (checkPreconditions in
	// pkg/drainer/controller/preconditions.go) stops at the condition Drained Succeeded of the earlier quarantine. So
	// the new pods stay on the cordoned node, and the remediation stage can create a RemediationRequest while they run.
	// NVSentinel drains the node again in a new session. The fix: the drain
	// stage decides again when the condition Drained is older than the last transition of Quarantined to True.
	// The unit spec "drains the node again when a later failure quarantines it after the release" of
	// pkg/drainer/controller/preconditions_test.go is pending for the same bug.
	PIt("drains the node again for a failure after the release of its quarantine", func(ctx SpecContext) {
		Expect(f.ResolveNode(ctx, node)).To(Succeed())
		f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
			v1alpha1.ReasonUnquarantined)

		pods := f.CreatePods(ctx, immediate, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, immediate, pods)

		f.Report(ctx, framework.NewIncident(node))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		f.WaitForPodsDeleted(ctx, immediate, pods)
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})

	// NVSentinel: node_drainer_test.go: TestNodeDrainerEvictionModes: drainer resumes work after restart
	It("continues a drain after a restart of the drainer", func(ctx SpecContext) {
		// The drainer does not drain a resolved Incident again (see the pending spec). So the spec starts a new
		// Incident: the cleanup of the node deletes the Incident.
		Expect(f.CleanupNode(ctx, node)).To(Succeed())
		Expect(f.SetNodeLabels(ctx, node, map[string]string{drainLabel: "true"})).To(Succeed())

		pods := f.CreatePods(ctx, allowCompletion, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, allowCompletion, pods)

		f.Report(ctx, framework.NewIncident(node))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		start := drainOf(ctx, node).StartTime

		Expect(f.RestartControllers(ctx, framework.Drainer)).To(Succeed())

		// The drain keeps its decision after the restart, and waits for the pods.
		Consistently(ctx, func(g Gomega) {
			incident, err := f.GetIncident(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(incident.Status.Conditions).To(ContainElement(And(
				HaveField("Type", v1alpha1.ConditionDrained), HaveField("Reason", v1alpha1.ReasonInProgress))))
			g.Expect(incident.Status.Drain).To(HaveField("StartTime", Equal(start)))
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
		f.ConsistentlyPodsExist(ctx, allowCompletion, pods)

		Expect(f.DeletePods(ctx, allowCompletion, pods)).To(Succeed())
		f.WaitForPodsDeleted(ctx, allowCompletion, pods)

		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(drainOf(ctx, node).StartTime).To(Equal(start))
	})
})
