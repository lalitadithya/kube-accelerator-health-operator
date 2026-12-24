package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// fullRule is the rule of the specs that cordons, taints and labels the node of a GpuXidError entry.
func fullRule() incidentv1alpha1.PipelineRule {
	rule := xidRule("gpu-xid-errors", checkMatch("GpuXidError"))
	rule.Quarantine.Label = &incidentv1alpha1.QuarantineLabel{Key: quarantineLabelKey, Value: "active"}

	return rule
}

// expectNoRecord checks that the Incident did not change since before: a repair writes no status.
func expectNoRecord(ctx context.Context, before *incidentv1alpha1.Incident) {
	GinkgoHelper()

	Expect(getIncident(ctx, before.Name).ResourceVersion).To(Equal(before.ResourceVersion), "a repair writes nothing")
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
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenManuallyUncordoned
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_EndedBySomeoneElse_CancelsAndNeverQuarantinesUntilARepeat/uncordon
	It("cordons the node again when someone uncordons it", func(ctx context.Context) {
		name := uniqueName("uncordon")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", fatalCheckMatch("GpuXidError"))))
		runController(env.Config, 1)
		createNode(ctx, name)
		createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))
		eventuallyQuarantined(ctx, name)
		quarantinedIncident := getIncident(ctx, name)

		updateNode(ctx, name, uncordon)

		Eventually(func() bool { return getNode(ctx, name).Spec.Unschedulable }).Should(BeTrue())
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
		Expect(incident.Status).To(Equal(quarantinedIncident.Status))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_StaleAnnotationOnRestart_TaintsAndCordon
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2ECordonAndTaint_ManualUntaint
	// NVSentinel: fault-quarantine/pkg/reconciler/cancel_retry_test.go: TestE2E_UncordonAndUntaintInOneUpdate_EndsTheSession
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_StaleAnnotationOnRestart_CordonOnly
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_StaleAnnotationOnRestart_TaintsOnly
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_EndedBySomeoneElse_CancelsAndNeverQuarantinesUntilARepeat/untaint
	It("is applied again in one Node update by the first pass after a restart when someone removed its cordon, its "+
		"taint and its label while the stage was down",
		func(ctx context.Context) {
			name := uniqueName("restart")
			earlier := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule()))
			createNode(ctx, name)
			createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", false))
			earlier.settle(ctx, name)
			quarantinedIncident := getIncident(ctx, name)

			nodeUpdates := countUpdates(ctx, getNode(ctx, name))
			updateNode(ctx, name, func(node *corev1.Node) {
				uncordon(node)
				removeTaint(xidTaintKey)(node)
				delete(node.Labels, quarantineLabelKey)
			})
			testStage := startStage(ctx)
			testStage.settle(ctx, name)

			Expect(nodeUpdates()).To(Equal(2), "the update of the spec, and the repair")
			expectNoRecord(ctx, quarantinedIncident)
			expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			expectFullQuarantine(ctx, name)
		})
})

var _ = Describe("A quarantine whose Node is gone", func() {
	It("fails its passes while the Node is gone, and applies itself to a new Node with the name",
		func(ctx context.Context) {
			name := uniqueName("node-again")
			testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))
			testStage.settle(ctx, name)
			quarantinedIncident := getIncident(ctx, name)

			deleteNode(ctx, name)
			_, err := testStage.pass(ctx, name)
			Expect(err).To(MatchError(ContainSubstring("failed to read node " + name + " from the cache")))
			expectNoRecord(ctx, quarantinedIncident)

			replacement := createNode(ctx, name)
			testStage.settle(ctx, name)

			expectNoRecord(ctx, quarantinedIncident)
			node := getNode(ctx, name)
			Expect(node.UID).To(Equal(replacement.UID))
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))
		})
})
