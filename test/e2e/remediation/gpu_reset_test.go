//go:build e2e

package remediation

import (
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// gpuResetReason is XID 119 of NVSentinel, a timeout of the GSP RPC, whose action COMPONENT_RESET resets the GPU.
const gpuResetReason = "GspRpcTimeout"

// NVSentinel: gpu_reset_test.go: TestGPUReset
var _ = Describe("The reset of a failed GPU", Ordered, func() {
	var (
		node, gpu, namespace string
		otherPods, gpuPods   []string
		states               *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.Real)

		namespace = f.CreateNamespace(ctx, workloadPrefix+"gpu-reset", nil)

		otherPods = f.CreatePods(ctx, namespace, node, 2, framework.PodOptions{})
		gpuPods = f.CreateGPUPods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, append(slices.Clone(otherPods), gpuPods...))

		gpu = f.PodGPU(ctx, namespace, gpuPods[0])
		GinkgoWriter.Printf("The pod %s uses the GPU %s\n", gpuPods[0], gpu)

		states = f.RecordStates(ctx, node)
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Can start node label watcher
	It("starts a watch of the states of the stages in the Incident of the node", func(ctx SpecContext) {
		Expect(states.States()).To(BeEmpty(), "the node %s has a state before its failure", node)
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Can send fatal health event
	It("reports a failure of the GPU whose recovery is a reset of the GPU", func(ctx SpecContext) {
		f.Report(ctx, framework.NewGPUIncident(node, gpu).WithReason(gpuResetReason))
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Node is cordoned
	It("quarantines the node", func(ctx SpecContext) {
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
		Expect(incident.Status.Drain).To(HaveField("Plan.Devices",
			ConsistOf(framework.DeviceSelector(framework.GPU, gpu))))
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: GPUReset CR is created and completes
	It("asks for a reset of the GPU, and waits after the success of the request", func(ctx SpecContext) {
		request := f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node,
			framework.DeviceSelector(framework.GPU, gpu), framework.ComponentReset))
		Expect(request.Spec.ImpactSelector).To(Equal(framework.DeviceSelector(framework.GPU, gpu)))
		Expect(request.Spec.RecoveryAction).To(Equal(framework.ComponentReset))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)

		Expect(f.CompleteRemediationRequest(ctx, request.Name, true, "The GPU reset")).To(Succeed())
		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
			HavePrefix("Step 2")), "the remediation waits for the failure to resolve")

		expectRemediation(ctx, node, planOf(v1alpha1.IncidentTypeDeviceFailed,
			framework.DeviceSelector(framework.GPU, gpu),
			v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeDevice, Action: framework.ComponentReset}))
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Can send healthy event
	It("reports the end of the GPU failure", func(ctx SpecContext) {
		f.Report(ctx, framework.NewGPUIncident(node, gpu).WithReason(gpuResetReason).Resolved())
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Node is uncordoned
	It("releases the node with no test after the reset of the GPU", func(ctx SpecContext) {
		released := waitForRelease(ctx, node, states)
		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(
			Equal(v1alpha1.ReasonSucceeded))
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Confirm pods not leveraging GPU not drained
	It("keeps the pods that do not use the GPU", func(ctx SpecContext) {
		f.ConsistentlyPodsExist(ctx, namespace, otherPods)
		Expect(f.DeletePods(ctx, namespace, otherPods)).To(Succeed())
	})

	// NVSentinel: gpu_reset_test.go: TestGPUReset: Observed NVSentinel expected state label changes
	It("recorded the states of the stages in order", func(ctx SpecContext) {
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
