//go:build e2e

package drainer

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The reasons of the failures of the GPU. GspRpcTimeout is XID 119 of NVSentinel.
const (
	gpuReason      = "GspRpcTimeout"
	laterGPUReason = "GpuDoubleBitEccError"
)

// NVSentinel: node_drainer_test.go: TestNodeDrainerPartialDrain
// The spec runs on a real node: the pod device mapper writes the GPUs of the pods of the example DRA driver. NVSentinel
// writes the annotation of the pods itself.
var _ = Describe("A partial drain", Ordered, func() {
	// prefix starts the name of the namespace of the pods. The pod policy selects the namespace with the pattern
	// `<prefix>-*`.
	const prefix = "e2e-partial-drain"

	var (
		node, namespace, failedPod, failedGPU string
		otherPods                             []string
		drain                                 *v1alpha1.DrainStatus
	)

	BeforeAll(func(ctx SpecContext) {
		namespace = f.CreateNamespace(ctx, prefix, nil)

		// No rule has a remediation section: NVSentinel scales fault-remediation to 0 here, so that it does not
		// remediate the GPU.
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

		// The format: a pod watch, not a 30 s poll, ends the drain, so the drain can end before a poll of the spec.
		Eventually(ctx, func(g Gomega) {
			g.Expect(f.Condition(ctx, node, v1alpha1.ConditionDrained)).To(HaveField("Reason",
				BeElementOf(v1alpha1.ReasonInProgress, v1alpha1.ReasonSucceeded)))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
		Expect(drainOf(ctx, node).Devices).To(ConsistOf(framework.DeviceSelector(framework.GPU, failedGPU)))

		f.WaitForPodsDeleted(ctx, namespace, []string{failedPod})

		condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded)
		Expect(condition.Message).To(Equal("Drained the pods of " + framework.GPU + " " + failedGPU +
			" with the rule " + drainRuleSet))

		f.ConsistentlyPodsExist(ctx, namespace, otherPods)

		// No rule with a remediation section matches, so the policy stops the remediation: the stage writes nothing.
		// The next spec then needs the later failure to remediate the GPU, as NVSentinel needs the second event after
		// it scales fault-remediation up.
		Expect(f.Condition(ctx, node, v1alpha1.ConditionRemediated)).To(BeNil())

		drain = drainOf(ctx, node)
	})

	// NVSentinel: node_drainer_test.go: TestNodeDrainerPartialDrain: Skip partial drain if pods using unhealthy GPU are already drained
	// The condition Remediated replaces the sequence of the state label of NVSentinel, from placeholder to
	// remediation-succeeded.
	It("does not drain again for a later failure of the GPU, and the GPU gets its remediation", func(ctx SpecContext) {
		// A second policy adds the remediation. The quarantine stage and the drainer do not restart, and keep the
		// policy of the container.
		f.UsePolicies(ctx, []string{framework.Remediation, framework.Revalidation}, remediationPolicy())

		// The incident service does not change the Incident for a report that has nothing new. So the later failure of
		// the GPU has another reason, where NVSentinel sends the same event again.
		f.Report(ctx, framework.NewGPUIncident(node, failedGPU).WithReason(laterGPUReason))

		request := f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node, 1))
		Expect(request.Spec.ImpactSelector).To(Equal(framework.DeviceSelector(framework.GPU, failedGPU)))
		Expect(request.Spec.RecoveryAction).To(Equal(framework.ComponentReset))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		Expect(f.CompleteRemediationRequest(ctx, request.Name, true, "The e2e test reset the GPU")).To(Succeed())
		f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		// The drain section keeps the scope of the drain, and the drain does not start again.
		Expect(f.Condition(ctx, node, v1alpha1.ConditionDrained)).To(And(
			HaveField("Status", metav1.ConditionTrue), HaveField("Reason", v1alpha1.ReasonSucceeded)))
		Expect(drainOf(ctx, node)).To(Equal(drain))

		f.ConsistentlyPodsExist(ctx, namespace, otherPods)
	})

	// NVSentinel: node_drainer_test.go: TestNodeDrainerPartialDrain: Partial drain is retried if the GPU UUID is missing
	// N/A: the incident service refuses a failure of a device that does not name the device. The prototype has no
	// metric of the partial drains: its entity label has no bound.
})
