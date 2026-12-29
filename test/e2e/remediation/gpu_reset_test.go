//go:build e2e

package remediation

import (
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// gpuResetReason is the reason of XID 119, a timeout of the GSP RPC, whose action COMPONENT_RESET resets the GPU.
const gpuResetReason = "GspRpcTimeout"

// NVSentinel: tests/gpu_reset_test.go: TestGPUReset
var _ = Describe("The reset of a failed GPU", Ordered, func() {
	var (
		nodeName, gpuID, namespace string
		otherPods, gpuPods         []string
		states                     *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		nodeName = f.SelectNode(ctx, framework.Real)

		namespace = f.CreateNamespace(ctx, workloadPrefix+"gpu-reset")

		otherPods = f.CreatePods(ctx, namespace, nodeName, 2, framework.PodOptions{})
		gpuPods = f.CreateGPUPods(ctx, namespace, nodeName, 1)
		f.WaitForPodsRunning(ctx, namespace, append(slices.Clone(otherPods), gpuPods...))

		gpuID = f.PodGPU(ctx, namespace, gpuPods[0])
		GinkgoWriter.Printf("The pod %s uses the GPU %s\n", gpuPods[0], gpuID)

		states = f.RecordStates(ctx, nodeName)
	})

	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Can start node label watcher
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Can send fatal health event
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Node is cordoned
	It("quarantines the node for a failure of the GPU whose recovery is a reset of the GPU", func(ctx SpecContext) {
		Expect(states.States()).To(BeEmpty(), "the node %s has a state before its failure", nodeName)

		f.Report(ctx, framework.NewGPUIncident(nodeName, gpuID).WithReason(gpuResetReason))
		waitForQuarantine(ctx, nodeName)
	})

	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Wait for pod leveraging GPU to be drained
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Confirm pods not leveraging GPU not drained
	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerPartialDrain
	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerPartialDrain: Execute partial drain
	It("drains only the pod of the failed GPU", func(ctx SpecContext) {
		f.WaitForPodsDeleted(ctx, namespace, gpuPods)
		f.ConsistentlyPodsExist(ctx, namespace, otherPods)

		condition := f.WaitForCondition(
			ctx,
			nodeName,
			incidentv1alpha1.ConditionDrained,
			metav1.ConditionTrue,
			incidentv1alpha1.ReasonSucceeded,
		)
		Expect(condition.Message).To(Equal("Drained the pods of " + framework.GPU + " " + gpuID))

		incident, err := f.GetIncident(ctx, nodeName)
		Expect(err).NotTo(HaveOccurred())
		Expect(incident.Status.Drain).NotTo(BeNil())
		Expect(incident.Status.Drain).To(HaveField("Plan.Devices", ConsistOf(framework.DeviceSelector(framework.GPU, gpuID))))
	})

	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: GPUReset CR is created and completes
	It("asks for a reset of the GPU, and waits after the success of the request", func(ctx SpecContext) {
		gpuSelector := framework.DeviceSelector(framework.GPU, gpuID)
		remediationRequestName := framework.RemediationRequestName(nodeName, gpuSelector, framework.ComponentReset)

		remediationRequest := f.WaitForRemediationRequest(ctx, remediationRequestName)
		Expect(remediationRequest.Spec.ImpactSelector).To(Equal(gpuSelector))
		Expect(remediationRequest.Spec.RecoveryAction).To(Equal(framework.ComponentReset))
		f.WaitForCondition(
			ctx,
			nodeName,
			incidentv1alpha1.ConditionRemediated,
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
		)

		Expect(f.CompleteRemediationRequest(ctx, remediationRequest.Name, true, "The GPU reset")).To(Succeed())
		Consistently(ctx, func() *metav1.Condition {
			return f.Condition(ctx, nodeName, incidentv1alpha1.ConditionRemediated)
		}).
			WithTimeout(framework.NeverTimeout).
			WithPolling(framework.Interval).
			Should(HaveField("Reason", incidentv1alpha1.ReasonInProgress), "the remediation waits for the impacts to resolve")

		resetStep := incidentv1alpha1.RecoveryStep{Scope: incidentv1alpha1.ScopeDevice, Action: framework.ComponentReset}
		expectRemediation(ctx, nodeName, planOf(incidentv1alpha1.IncidentTypeDeviceFailed, gpuSelector, resetStep))
	})

	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Can send healthy event
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Node is uncordoned
	It("releases the node with no test after the end of the GPU failure", func(ctx SpecContext) {
		resolved := framework.NewGPUIncident(nodeName, gpuID).
			WithReason(gpuResetReason).
			Resolved()
		f.Report(ctx, resolved)

		released := waitForRelease(ctx, nodeName, states)
		remediatedReason := incidentv1alpha1.ConditionReason(released.Status.Conditions, incidentv1alpha1.ConditionRemediated)
		Expect(remediatedReason).To(Equal(incidentv1alpha1.ReasonSucceeded))
	})
})
