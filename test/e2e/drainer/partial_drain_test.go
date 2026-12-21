//go:build e2e

package drainer

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The reasons of the failures of the GPU.
const (
	// gpuReason is the reason of the first failure of the GPU: XID 119 of NVSentinel.
	gpuReason = "GspRpcTimeout"
	// laterGPUReason is the reason of the later failure of the GPU.
	laterGPUReason = "GpuDoubleBitEccError"
)

// NVSentinel: node_drainer_test.go: TestNodeDrainerPartialDrain
var _ = Describe("A partial drain", Ordered, func() {
	const prefix = "e2e-partial-drain"

	var (
		node, namespace, failedPod, failedGPU string
		otherPods                             []string
		drain                                 *v1alpha1.DrainStatus
	)

	BeforeAll(func(ctx SpecContext) {
		namespace = f.CreateNamespace(ctx, prefix, nil)

		f.UsePolicies(ctx, policyControllers,
			drainerPolicy(quarantineRule(nil), drainRule(podPolicy(v1alpha1.DrainModeEvict, prefix+"-*"))))

		node = selectNode(ctx, framework.Real)

		cpuPods := f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		gpuPods := f.CreateGPUPods(ctx, namespace, node, 2, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, append(cpuPods, gpuPods...))

		failedPod = gpuPods[0]
		failedGPU = f.PodGPU(ctx, namespace, failedPod)
		Expect(f.PodGPU(ctx, namespace, gpuPods[1])).NotTo(Equal(failedGPU))

		otherPods = append(cpuPods, gpuPods[1])
	})

	// NVSentinel: node_drainer_test.go: TestNodeDrainerPartialDrain: Execute partial drain
	It("evicts only the pod of the failed GPU", func(ctx SpecContext) {
		f.Report(ctx, framework.NewGPUIncident(node, failedGPU).WithReason(gpuReason))

		Eventually(ctx, func(g Gomega) {
			g.Expect(f.Condition(ctx, node, v1alpha1.ConditionDrained)).To(HaveField("Reason",
				BeElementOf(v1alpha1.ReasonInProgress, v1alpha1.ReasonSucceeded)))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
		Expect(drainOf(ctx, node)).To(HaveField("Plan.Devices",
			ConsistOf(framework.DeviceSelector(framework.GPU, failedGPU))))

		f.WaitForPodsDeleted(ctx, namespace, []string{failedPod})

		condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded)
		Expect(condition.Message).To(Equal("Drained the pods of " + framework.GPU + " " + failedGPU))

		f.ConsistentlyPodsExist(ctx, namespace, otherPods)

		Expect(f.Condition(ctx, node, v1alpha1.ConditionRemediated)).To(BeNil())

		drain = drainOf(ctx, node)
	})

	// NVSentinel: node_drainer_test.go: TestNodeDrainerPartialDrain: Skip partial drain if pods using unhealthy GPU are already drained
	It("does not drain again for a later failure of the GPU, and the GPU gets its remediation", func(ctx SpecContext) {
		f.UsePolicies(ctx, []string{framework.Remediation}, remediationPolicy())

		f.Report(ctx, framework.NewGPUIncident(node, failedGPU).WithReason(laterGPUReason))

		request := f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node,
			framework.DeviceSelector(framework.GPU, failedGPU), framework.ComponentReset))
		Expect(request.Spec.ImpactSelector).To(Equal(framework.DeviceSelector(framework.GPU, failedGPU)))
		Expect(request.Spec.RecoveryAction).To(Equal(framework.ComponentReset))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		Expect(f.CompleteRemediationRequest(ctx, request.Name, true, "The e2e test reset the GPU")).To(Succeed())
		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
			HavePrefix("Step 2")), "the remediation waits for the failure to resolve")

		Expect(f.Condition(ctx, node, v1alpha1.ConditionDrained)).To(And(
			HaveField("Status", metav1.ConditionTrue), HaveField("Reason", v1alpha1.ReasonSucceeded)))
		Expect(drainOf(ctx, node).Plan).To(Equal(drain.Plan), "the later failure gives the same plan")

		f.ConsistentlyPodsExist(ctx, namespace, otherPods)
	})

	// NVSentinel: node_drainer_test.go: TestNodeDrainerPartialDrain: Partial drain is retried if the GPU UUID is missing
})
