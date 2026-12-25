//go:build e2e

package drainer

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// systemNamespace is the namespace of the system pods of the specs.
const systemNamespace = "kube-system"

// deleteTimeout is the timeout of the mode DeleteAfterTimeout.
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
		nodeName                 string
		immediateNamespace       string
		allowCompletionNamespace string
		deleteAfterNamespace     string
		labelledNamespace        string
		systemPods               []string
		immediatePods            []string
		waitPods                 []string
		deletePods               []string
		finalizerPod             string
		labelledPods             map[string]string
	)

	BeforeAll(func(ctx SpecContext) {
		immediateNamespace = f.CreateNamespace(ctx, immediatePrefix)
		allowCompletionNamespace = f.CreateNamespace(ctx, allowCompletionPrefix)
		deleteAfterNamespace = f.CreateNamespace(ctx, deleteAfterPrefix)
		labelledNamespace = f.CreateNamespace(ctx, labelledPrefix)

		podPoliciesRule := drainRule(
			podPolicy(incidentv1alpha1.DrainModeSkip, "kube-*"),
			incidentv1alpha1.PodPolicy{
				Namespaces:  []string{labelledPrefix + "-*"},
				PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"protected": "yes"}},
				Mode:        incidentv1alpha1.DrainModeWaitForCompletion,
			},
			incidentv1alpha1.PodPolicy{
				Namespaces: []string{labelledPrefix + "-*"},
				PodSelector: &metav1.LabelSelector{
					MatchExpressions: []metav1.LabelSelectorRequirement{{
						Key:      "role",
						Operator: metav1.LabelSelectorOpIn,
						Values:   []string{"worker", "overlap"},
					}},
				},
				Mode: incidentv1alpha1.DrainModeEvict,
			},
			incidentv1alpha1.PodPolicy{
				Namespaces:  []string{labelledPrefix + "-*"},
				PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "bounded"}},
				Mode:        incidentv1alpha1.DrainModeDeleteAfterTimeout,
				Timeout:     &metav1.Duration{Duration: deleteTimeout},
			},
			podPolicy(incidentv1alpha1.DrainModeEvict, immediatePrefix+"-*"),
			deleteAfterTimeout(deleteTimeout, deleteAfterPrefix+"-*"),
			podPolicy(incidentv1alpha1.DrainModeWaitForCompletion, allowCompletionPrefix+"-*"),
		)
		f.UsePolicies(ctx, drainerPolicy(quarantineRule(nil), podPoliciesRule))

		nodeName = selectNode(ctx, framework.KWOK)

		systemPods = f.CreatePods(ctx, systemNamespace, nodeName, 1, framework.PodOptions{})
		DeferCleanup(func(ctx context.Context) {
			Expect(f.DeletePods(ctx, systemNamespace, systemPods)).To(Succeed())
			f.WaitForPodsDeleted(ctx, systemNamespace, systemPods)
		})

		immediatePods = f.CreatePods(ctx, immediateNamespace, nodeName, 1, framework.PodOptions{})
		finalizerPod = f.CreatePods(ctx, immediateNamespace, nodeName, 1, framework.PodOptions{
			Finalizers: []string{framework.TestLabelPrefix + "block-deletion"},
		})[0]
		waitPods = f.CreatePods(ctx, allowCompletionNamespace, nodeName, 1, framework.PodOptions{})
		deletePods = f.CreatePods(ctx, deleteAfterNamespace, nodeName, 1, framework.PodOptions{})

		workloadLabels := map[string]map[string]string{
			"worker":    {"role": "worker"},
			"protected": {"role": "overlap", "protected": "yes"},
			"bounded":   {"role": "bounded"},
			"unmatched": nil,
		}

		labelledPods = map[string]string{}

		for workload, labels := range workloadLabels {
			labelledPods[workload] = f.CreatePods(ctx, labelledNamespace, nodeName, 1, framework.PodOptions{Labels: labels})[0]
		}

		f.WaitForPodsRunning(ctx, systemNamespace, systemPods)
		f.WaitForPodsRunning(ctx, immediateNamespace, append([]string{finalizerPod}, immediatePods...))
		f.WaitForPodsRunning(ctx, allowCompletionNamespace, waitPods)
		f.WaitForPodsRunning(ctx, deleteAfterNamespace, deletePods)

		for _, name := range labelledPods {
			f.WaitForPodsRunning(ctx, labelledNamespace, []string{name})
		}
	})

	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerEvictionModes: all eviction modes in single drain cycle
	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerEvictionModes: drainer resumes work after restart
	// NVSentinel: tests/node_drainer_pod_policies_test.go: TestNodeDrainerPodPolicies: policies isolate workloads and survive a drainer restart
	It("moves each pod in the mode of its first pod policy in one drain, also after a restart of the drainer, and "+
		"keeps the system pods and the pods that no pod policy selects",
		func(ctx SpecContext) {
			DeferCleanup(func(ctx context.Context) {
				Expect(f.RemovePodFinalizers(ctx, immediateNamespace, finalizerPod)).To(Succeed())
			})

			f.Report(ctx, framework.NewIncident(nodeName))

			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)

			startedAt := drainOf(ctx, nodeName).StartedAt
			Expect(startedAt).NotTo(BeNil(), "the first step of the drain records its start")

			start := startedAt.Time

			By("Evict: the drain evicts the pods at once, also a pod that its labels select")
			f.WaitForPodsDeleted(ctx, immediateNamespace, immediatePods)
			f.WaitForPodsDeleted(ctx, labelledNamespace, []string{labelledPods["worker"]})

			By("Evict: a pod with a finalizer stays in termination")
			Expect(f.DeletePods(ctx, immediateNamespace, []string{finalizerPod})).To(Succeed())
			Eventually(ctx, func(g Gomega) {
				pod, err := f.GetPod(ctx, immediateNamespace, finalizerPod)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pod.DeletionTimestamp).NotTo(BeNil())
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())
			Consistently(ctx, func() error {
				_, err := f.GetPod(ctx, immediateNamespace, finalizerPod)
				return err
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("The drain goes on after a restart of the drainer")
			Expect(f.RestartControllers(ctx, framework.ControllerManager)).To(Succeed())

			By("Skip and WaitForCompletion: the pods stay, also a pod whose first pod policy is WaitForCompletion")
			consistentlyPodsStay(ctx, framework.NeverTimeout, map[string][]string{
				systemNamespace:          systemPods,
				allowCompletionNamespace: waitPods,
				labelledNamespace:        {labelledPods["protected"], labelledPods["unmatched"]},
			})

			By("DeleteAfterTimeout: the pods stay until the timeout from the start of the drain")

			if remaining := time.Until(start.Add(deleteTimeout - 5*time.Second)); remaining > 0 {
				consistentlyPodsStay(ctx, remaining, map[string][]string{
					allowCompletionNamespace: waitPods,
					deleteAfterNamespace:     deletePods,
					labelledNamespace:        {labelledPods["bounded"]},
				})
			}

			By("DeleteAfterTimeout: the drain deletes the pods after the timeout, and does not wait for WaitForCompletion")
			f.WaitForPodsDeleted(ctx, deleteAfterNamespace, deletePods)
			f.WaitForPodsDeleted(ctx, labelledNamespace, []string{labelledPods["bounded"]})

			By("WaitForCompletion: the pods still stay, and the drain waits for them")
			expectPodsRunning(ctx, allowCompletionNamespace, waitPods...)
			expectPodsRunning(ctx, labelledNamespace, labelledPods["protected"])
			drained := f.Condition(ctx, nodeName, incidentv1alpha1.ConditionDrained)
			Expect(drained).To(HaveField("Reason", incidentv1alpha1.ReasonInProgress))

			By("WaitForCompletion: the drain ends after the pods end")
			Expect(f.DeletePods(ctx, allowCompletionNamespace, waitPods)).To(Succeed())
			f.WaitForPodsDeleted(ctx, allowCompletionNamespace, waitPods)
			completePod(ctx, labelledNamespace, labelledPods["protected"])

			condition := f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)
			Expect(condition.Message).To(Equal("Drained the node"))
			Expect(drainOf(ctx, nodeName)).To(HaveField("Plan.Devices", BeEmpty()))

			By("The drain keeps the pod that no pod policy selects, the completed pod and the system pods")
			expectPodsRunning(ctx, labelledNamespace, labelledPods["unmatched"])

			protected, err := f.GetPod(ctx, labelledNamespace, labelledPods["protected"])
			Expect(err).NotTo(HaveOccurred())
			Expect(protected.DeletionTimestamp).To(BeNil())
			Expect(protected.Status.Phase).To(Equal(corev1.PodSucceeded))

			f.ConsistentlyPodsExist(ctx, systemNamespace, systemPods)
		})
})
