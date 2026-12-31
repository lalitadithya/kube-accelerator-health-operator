package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// fullRule is the rule of the specs that cordons, taints and labels the node of a GpuXidError entry.
func fullRule() incidentv1alpha1.PipelineRule {
	rule := xidRule("gpu-xid-errors", checkMatch("GpuXidError"))
	rule.Quarantine.Label = &incidentv1alpha1.QuarantineLabel{Key: quarantineLabelKey, Value: "active"}

	return rule
}

// expectNoRecord checks that the Incident did not change since before: the stage wrote no status.
func expectNoRecord(ctx context.Context, before *incidentv1alpha1.Incident) {
	GinkgoHelper()

	Expect(getIncident(ctx, before.Name).ResourceVersion).To(Equal(before.ResourceVersion), "the stage writes nothing")
}

// expectFullQuarantine checks that the node has the cordon, the taint and the label of fullRule.
func expectFullQuarantine(ctx context.Context, name string) {
	GinkgoHelper()

	node := getNode(ctx, name)
	Expect(node.Spec.Unschedulable).To(BeTrue())
	Expect(taintsOf(node)).To(ConsistOf(xidTaint))
	Expect(node.Labels).To(HaveKeyWithValue(quarantineLabelKey, "active"))
}

var _ = Describe("A quarantine that someone else changes on the Node", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ManualUncordonWithCancellation
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2ECordonAndTaint_ManualUncordon
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_EndedBySomeoneElse_CancelsAndNeverQuarantinesUntilARepeat/uncordon
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_StaleAnnotationOnRestart_TaintsAndCordon
	It("puts back in one Node update the cordon, the taint and the label that someone removes, and writes no status",
		func(ctx context.Context) {
			name := uniqueName("repair")
			createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), fullRule()))
			runController(1)
			createNode(ctx, name)
			createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))
			eventuallyQuarantined(ctx, name)
			expectFullQuarantine(ctx, name)
			quarantinedIncident := getIncident(ctx, name)

			nodeUpdates := countUpdates(ctx, getNode(ctx, name))
			updateNode(ctx, name, func(node *corev1.Node) {
				uncordon(node)
				removeTaint(xidTaintKey)(node)
				delete(node.Labels, quarantineLabelKey)
			})

			Eventually(func() bool { return getNode(ctx, name).Spec.Unschedulable }).Should(BeTrue())
			expectFullQuarantine(ctx, name)
			Expect(nodeUpdates()).To(Equal(2), "the update of the spec, and the repair")
			expectNoRecord(ctx, quarantinedIncident)
		})
})
