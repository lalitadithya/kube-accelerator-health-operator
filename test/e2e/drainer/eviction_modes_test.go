//go:build e2e

package drainer

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// systemNamespace is the namespace of the system pods of the specs.
const systemNamespace = "kube-system"

// deleteTimeout is the timeout of the mode DeleteAfterTimeout, as deleteAfterTimeoutMinutes in nd-all-modes.yaml.
const deleteTimeout = time.Minute

// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerEvictionModes
// NVSentinel: tests/node_drainer_pod_policies_test.go: TestNodeDrainerPodPolicies
var _ = Describe("The drain modes and the pod policies", Ordered, func() {
	const (
		immediatePrefix       = "e2e-immediate"
		allowCompletionPrefix = "e2e-allowcompletion"
		deleteAfterPrefix     = "e2e-delete-timeout"
		labelledPrefix        = "e2e-pod-policies"
	)

	var (
		node                                              string
		immediate, allowCompletion, deleteAfter, labelled string
		systemPods, immediatePods, waitPods, deletePods   []string
		finalizerPod                                      string
		labelledPods                                      map[string]string
	)

	BeforeAll(func(ctx SpecContext) {
		immediate = f.CreateNamespace(ctx, immediatePrefix)
		allowCompletion = f.CreateNamespace(ctx, allowCompletionPrefix)
		deleteAfter = f.CreateNamespace(ctx, deleteAfterPrefix)
		labelled = f.CreateNamespace(ctx, labelledPrefix)

		f.UsePolicies(ctx, drainerPolicy(quarantineRule(nil), drainRule(
			podPolicy(v1alpha1.DrainModeSkip, "kube-*"),
			v1alpha1.PodPolicy{
				Namespaces:  []string{labelledPrefix + "-*"},
				PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"protected": "yes"}},
				Mode:        v1alpha1.DrainModeWaitForCompletion,
			},
			v1alpha1.PodPolicy{
				Namespaces: []string{labelledPrefix + "-*"},
				PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key: "role", Operator: metav1.LabelSelectorOpIn, Values: []string{"worker", "overlap"},
				}}},
				Mode: v1alpha1.DrainModeEvict,
			},
			v1alpha1.PodPolicy{
				Namespaces:  []string{labelledPrefix + "-*"},
				PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "bounded"}},
				Mode:        v1alpha1.DrainModeDeleteAfterTimeout,
				Timeout:     &metav1.Duration{Duration: deleteTimeout},
			},
			podPolicy(v1alpha1.DrainModeEvict, immediatePrefix+"-*"),
			deleteAfterTimeout(deleteTimeout, deleteAfterPrefix+"-*"),
			podPolicy(v1alpha1.DrainModeWaitForCompletion, allowCompletionPrefix+"-*"),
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

		labelledPods = map[string]string{}
		for workload, labels := range map[string]map[string]string{
			"worker":    {"role": "worker"},
			"protected": {"role": "overlap", "protected": "yes"},
			"bounded":   {"role": "bounded"},
			"unmatched": nil,
		} {
			labelledPods[workload] = f.CreatePods(ctx, labelled, node, 1, framework.PodOptions{Labels: labels})[0]
		}

		f.WaitForPodsRunning(ctx, systemNamespace, systemPods)
		f.WaitForPodsRunning(ctx, immediate, append([]string{finalizerPod}, immediatePods...))
		f.WaitForPodsRunning(ctx, allowCompletion, waitPods)
		f.WaitForPodsRunning(ctx, deleteAfter, deletePods)

		for _, name := range labelledPods {
			f.WaitForPodsRunning(ctx, labelled, []string{name})
		}
	})

	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerEvictionModes: all eviction modes in single drain cycle
	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerEvictionModes: drainer resumes work after restart
	// NVSentinel: tests/node_drainer_pod_policies_test.go: TestNodeDrainerPodPolicies: policies isolate workloads and survive a drainer restart
	It("moves each pod in the mode of its first pod policy in one drain, also after a restart of the drainer, and "+
		"keeps the system pods and the pods that no pod policy selects", func(ctx SpecContext) {
		DeferCleanup(func(ctx context.Context) {
			Expect(f.RemovePodFinalizers(ctx, immediate, finalizerPod)).To(Succeed())
		})

		f.Report(ctx, framework.NewIncident(node))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		start := incident.CreationTimestamp.Time

		By("Evict: the drain evicts the pods at once, also a pod that its labels select")
		f.WaitForPodsDeleted(ctx, immediate, immediatePods)
		f.WaitForPodsDeleted(ctx, labelled, []string{labelledPods["worker"]})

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

		By("The drain goes on after a restart of the drainer")
		Expect(f.RestartControllers(ctx, framework.ControllerManager)).To(Succeed())

		By("Skip and WaitForCompletion: the pods stay, also a pod whose first pod policy is WaitForCompletion")
		consistentlyPodsStay(ctx, framework.NeverTimeout, map[string][]string{
			systemNamespace: systemPods, allowCompletion: waitPods,
			labelled: {labelledPods["protected"], labelledPods["unmatched"]},
		})

		By("DeleteAfterTimeout: the pods stay until the timeout from the creation of the Incident")
		if wait := time.Until(start.Add(deleteTimeout - 5*time.Second)); wait > 0 {
			consistentlyPodsStay(ctx, wait, map[string][]string{
				allowCompletion: waitPods, deleteAfter: deletePods, labelled: {labelledPods["bounded"]},
			})
		}

		By("DeleteAfterTimeout: the drain deletes the pods after the timeout, and does not wait for WaitForCompletion")
		f.WaitForPodsDeleted(ctx, deleteAfter, deletePods)
		f.WaitForPodsDeleted(ctx, labelled, []string{labelledPods["bounded"]})

		By("WaitForCompletion: the pods still stay, and the drain waits for them")
		expectPodsRunning(ctx, allowCompletion, waitPods...)
		expectPodsRunning(ctx, labelled, labelledPods["protected"])
		Expect(f.Condition(ctx, node, v1alpha1.ConditionDrained)).To(HaveField("Reason", v1alpha1.ReasonInProgress))

		By("WaitForCompletion: the drain ends after the pods end")
		Expect(f.DeletePods(ctx, allowCompletion, waitPods)).To(Succeed())
		f.WaitForPodsDeleted(ctx, allowCompletion, waitPods)
		completePod(ctx, labelled, labelledPods["protected"])

		condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded)
		Expect(condition.Message).To(Equal("Drained the node"))
		Expect(drainOf(ctx, node)).To(HaveField("Plan.Devices", BeEmpty()))

		By("The drain keeps the pod that no pod policy selects, the completed pod and the system pods")
		expectPodsRunning(ctx, labelled, labelledPods["unmatched"])

		protected, err := f.GetPod(ctx, labelled, labelledPods["protected"])
		Expect(err).NotTo(HaveOccurred())
		Expect(protected.DeletionTimestamp).To(BeNil())
		Expect(protected.Status.Phase).To(Equal(corev1.PodSucceeded))

		f.ConsistentlyPodsExist(ctx, systemNamespace, systemPods)
	})
})
