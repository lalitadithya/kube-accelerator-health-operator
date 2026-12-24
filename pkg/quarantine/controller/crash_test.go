package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("A pass whose write fails", func() {
	expectFailedPass := func(ctx context.Context, testStage *quarantineStage, name string) {
		GinkgoHelper()

		_, err := testStage.pass(ctx, name)
		Expect(err).To(MatchError(ContainSubstring("denied by the spec")))
	}

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterStartNodeUpdate_RecordsTheSessionOnce
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestNewPlan_NodesAndViews_ChooseTheFirstStep1Rule/an uncordon of a start that a crash left unrecorded records the cancel
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterReleaseNodeUpdate_RecordsReleased
	It("records once a quarantine whose Node update a stage made before it stopped", func(ctx context.Context) {
		name := uniqueName("crash-start")
		testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("xid-rule", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		incident := createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))

		allow := denyUpdates(ctx, incident, "status")
		expectFailedPass(ctx, testStage, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		Expect(getIncident(ctx, name).Status.Quarantine).To(BeNil())

		allow()
		startStage(ctx).settle(ctx, name)

		quarantinedIncident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
		Expect(quarantinedIncident.Status.Quarantine.Plan).To(And(
			HaveField("Cordon", Not(BeNil())),
			HaveField("Taints", HaveLen(1)),
		))

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_FailedStartNodeUpdate_NeverRecordsOrCordons
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_FailedJoin_NeverReleasesWhileTheFaultIsOpen
	// NVSentinel: fault-quarantine/pkg/reconciler/recovery_node_test.go: TestFinalRecoveryRetriesAfterAtomicUnquarantineFailure
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_EmptyTaintKeyOrValue
	It("neither records nor cordons while the Node updates fail, and quarantines the node once they work",
		func(ctx context.Context) {
			name := uniqueName("failed-start")
			testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("xid-rule", checkMatch("GpuXidError"))))
			node := createNode(ctx, name)
			createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))
			allow := denyUpdates(ctx, node, "")

			expectFailedPass(ctx, testStage, name)
			expectFailedPass(ctx, testStage, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			incident := getIncident(ctx, name)
			Expect(incident.Status.Conditions).To(BeEmpty())
			Expect(incident.Status.Quarantine).To(BeNil())

			allow()
			testStage.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
		})
})
