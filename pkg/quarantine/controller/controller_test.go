package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// eventuallyQuarantined waits until the controller quarantines the node: the condition Quarantined and the cordon.
func eventuallyQuarantined(ctx context.Context, name string) {
	GinkgoHelper()

	Eventually(func(g Gomega) {
		incident := getIncident(ctx, name)
		g.Expect(meta.IsStatusConditionTrue(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(BeTrue())
		g.Expect(incident.Status.Quarantine).NotTo(BeNil())
		g.Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
	}).Should(Succeed())
}

// settledPasses waits until the passes of the stage stop for a second, and returns their number.
func settledPasses() float64 {
	GinkgoHelper()

	var settled float64

	Eventually(func(g Gomega) bool {
		first, err := testenv.Passes(Name)
		g.Expect(err).NotTo(HaveOccurred())

		time.Sleep(time.Second)

		settled, err = testenv.Passes(Name)
		g.Expect(err).NotTo(HaveOccurred())

		return first == settled
	}).Should(BeTrue())

	return settled
}

var _ = Describe("The controller", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ColdStartRecoversMissedFatalEvent
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MultipleNodesSimultaneous
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/quarantined node
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterCancelRecord_CleansWithoutASecondRecord
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_ReCordonBeforeTheRecord_StillCancels
	It("quarantines the node of an Incident that was open before it started, with the rules of the chart and a "+
		"circuit breaker, and a restart writes nothing more",
		func(ctx context.Context) {
			name := uniqueName("before-start")
			rule := xidRule("nvlink-failure", fatalCheckMatch("GpuNvlinkWatch"))
			rule.Quarantine.Label = &incidentv1alpha1.QuarantineLabel{Key: quarantineLabelKey, Value: "nvlink"}
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("100%"))}
			createPolicies(ctx, breakerPolicy(circuitBreaker, rule))
			createNode(ctx, name)
			createIncident(ctx, name, checkEntry("GpuNvlinkWatch", "gpu-0", true))
			config := configWithChartRules(ctx)

			stop := runController(config, 1)

			eventuallyQuarantined(ctx, name)
			node := getNode(ctx, name)
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))
			Expect(node.Labels).To(HaveKeyWithValue(quarantineLabelKey, "nvlink"))
			stop()

			before := objectVersions(ctx, name)

			runController(config, 1)

			Consistently(func() string { return objectVersions(ctx, name) }).
				WithTimeout(2 * time.Second).
				Should(Equal(before))
		})

	It("runs no pass for an update of the Node that changes only a field that the cache drops", func(ctx context.Context) {
		name := uniqueName("dropped-field")
		createPolicies(ctx, pipelinePolicy(uniqueName("policy"), xidRule("nvlink-failure", fatalCheckMatch("GpuNvlinkWatch"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkEntry("GpuNvlinkWatch", "gpu-0", true))

		runController(env.Config, 1)
		eventuallyQuarantined(ctx, name)

		before := settledPasses()

		node := getNode(ctx, name)
		node.Status.NodeInfo.KernelVersion = "6.8.0-" + uniqueName("kernel")
		Expect(env.Client.Status().Update(ctx, node)).To(Succeed())

		Consistently(func() (float64, error) { return testenv.Passes(Name) }).
			WithTimeout(2 * time.Second).
			Should(Equal(before))
	})
})
