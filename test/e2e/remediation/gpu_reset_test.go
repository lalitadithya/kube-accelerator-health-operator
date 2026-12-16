//go:build e2e

package remediation

import (
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// gpuResetReason is the reason of the GPU failure of the spec: XID 119 of NVSentinel, a timeout of the GSP RPC. Its
// recommended action is COMPONENT_RESET, which resets the GPU.
const gpuResetReason = "GspRpcTimeout"

// gpuFailure returns the failure of the GPU of framework.NewGPUIncident, with the reason of the spec. Its recovery is
// a reset of the GPU.
func gpuFailure(node, gpu string) *framework.IncidentBuilder {
	return framework.NewGPUIncident(node, gpu).WithReason(gpuResetReason)
}

// NVSentinel: gpu_reset_test.go: TestGPUReset
var _ = Describe("The reset of a failed GPU", Ordered, func() {
	var (
		node, gpu, namespace string
		otherPods, gpuPods   []string
		states               *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		// Only a real worker node has the GPUs of the example DRA driver, and the pod device mapper.
		node = f.SelectNode(ctx, framework.Real)

		namespace = f.CreateNamespace(ctx, workloadPrefix+"gpu-reset", nil)

		otherPods = f.CreatePods(ctx, namespace, node, 2, framework.PodOptions{})
		gpuPods = f.CreateGPUPods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, append(slices.Clone(otherPods), gpuPods...))

		gpu = f.PodGPU(ctx, namespace, gpuPods[0])
		GinkgoWriter.Printf("The pod %s uses the GPU %s\n", gpuPods[0], gpu)

		// The record must last until the last spec. Its DeferCleanup stops it at the end of a spec that starts it.
		// Thus BeforeAll starts it, and not the first spec.
		states = f.RecordStates(ctx, node)
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Can start node label watcher
	It("starts a watch of the states of the stages in the Incident of the node", func(ctx SpecContext) {
		// The watch runs before the failure. Thus it records each state of the stages.
		Expect(states.States()).To(BeEmpty(), "the node %s has a state before its failure", node)
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Can send fatal health event
	It("reports a failure of the GPU whose recovery is a reset of the GPU", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu))
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Node is cordoned
	It("quarantines the node", func(ctx SpecContext) {
		// The condition Quarantined names the rule, in place of the labels cordon-by and cordon-reason of NVSentinel.
		// The prototype writes no node condition.
		waitForQuarantine(ctx, node)
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Wait for pod leveraging GPU to be drained
	It("drains only the pod of the failed GPU", func(ctx SpecContext) {
		f.WaitForPodsDeleted(ctx, namespace, gpuPods)
		f.ConsistentlyPodsExist(ctx, namespace, otherPods)

		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(incident.Status.Drain).NotTo(BeNil())
		Expect(incident.Status.Drain.RuleSet).To(Equal(drainRuleSet))
		Expect(incident.Status.Drain.Devices).To(ConsistOf(framework.DeviceSelector(framework.GPU, gpu)))
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: GPUReset CR is created and completes
	It("asks for a reset of the GPU, and records the success of the request", func(ctx SpecContext) {
		request := f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node, 1))
		Expect(request.Spec.ImpactSelector).To(Equal(framework.DeviceSelector(framework.GPU, gpu)))
		Expect(request.Spec.RecoveryAction).To(Equal(framework.ComponentReset))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)

		// The spec does the work of the remediation plugin. The prototype has no janitor: no reset Job, and no restart
		// of the pods of the GPU operator.
		Expect(f.CompleteRemediationRequest(ctx, request.Name, true, "The GPU reset")).To(Succeed())
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		expectRemediation(ctx, node, v1alpha1.RemediationStatus{
			RuleSet: remediationRuleSet,
			Action:  framework.ComponentReset,
			Target:  new(framework.DeviceSelector(framework.GPU, gpu)),
			Request: request.Name,
		})
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Can send healthy event
	It("reports the end of the GPU failure", func(ctx SpecContext) {
		f.Report(ctx, gpuFailure(node, gpu).Resolved())
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Node is uncordoned
	It("releases the node with no validation after the drain of the GPU", func(ctx SpecContext) {
		// The condition Quarantined replaces the label uncordon-by of NVSentinel. The prototype writes no node
		// condition.
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRevalidated, metav1.ConditionFalse, v1alpha1.ReasonStopped)
		waitForRelease(ctx, node)
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Confirm pods not leveraging GPU not drained
	It("keeps the pods that do not use the GPU", func(ctx SpecContext) {
		f.ConsistentlyPodsExist(ctx, namespace, otherPods)
		Expect(f.DeletePods(ctx, namespace, otherPods)).To(Succeed())
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Observed NVSentinel expected state label changes
	It("recorded the states of the stages in order", func(ctx SpecContext) {
		// The states are the values of the state label of NVSentinel, from `quarantined` to `remediation-succeeded`.
		// The release replaces the removal of the label.
		Eventually(ctx, func() error {
			return framework.InOrder(states.States(), framework.StateQuarantined, framework.StateDraining,
				framework.StateDrainSucceeded, framework.StateRemediating, framework.StateRemediationSucceeded,
				framework.StateReleased)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		observed := states.States()
		GinkgoWriter.Printf("The states of the stages: %v\n", observed)

		Expect(observed).NotTo(ContainElement(framework.StateRemediationFailed), "the remediation failed")
	})
})
