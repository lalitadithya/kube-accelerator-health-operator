package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of a quarantine that someone else changes on the Node: step 1 of the pass applies the recorded quarantine
// again, and records nothing. Then the specs of a quarantine whose Node is gone.

// reasonNodeDeleted is the reason of the condition Quarantined at the end of a quarantine for a deleted Node. The stage
// no longer ends a quarantine for a deleted Node, and the pending specs of that end keep the reason.
const reasonNodeDeleted = "NodeDeleted"

// fullRule is the rule of the specs that cordons, taints and labels the node of a GpuXidError failure.
func fullRule() v1alpha1.QuarantineRule {
	rule := xidRule("gpu-xid-errors", checkMatch("GpuXidError"))
	rule.Label = &v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: "active"}

	return rule
}

// expectNoRecord checks that the Incident did not change since before: a repair writes no status.
func expectNoRecord(ctx context.Context, before *v1alpha1.Incident) {
	GinkgoHelper()

	Expect(getIncident(ctx, before.Name).ResourceVersion).To(Equal(before.ResourceVersion), "a repair writes nothing")
}

// expectFullQuarantine checks that the node has the cordon, the taint and the label of fullRule.
func expectFullQuarantine(ctx context.Context, name string) {
	GinkgoHelper()

	node := getNode(ctx, name)
	Expect(node.Spec.Unschedulable).To(BeTrue())
	Expect(taintsOf(node)).To(ConsistOf(xidTaint))
	Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))
}

var _ = Describe("A quarantine that someone else changes on the Node", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ManualUncordonWithCancellation
	// fault-quarantine cancels the quarantine. Here the Node watch queues the Incident, and the stage cordons it again.
	It("cordons the node again when someone uncordons it", func(ctx context.Context) {
		name := uniqueName("uncordon")
		createPolicies(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", fatalCheckMatch("GpuXidError"))))
		runController()
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		eventuallyQuarantined(ctx, name)
		quarantinedIncident := getIncident(ctx, name)

		updateNode(ctx, name, uncordon)

		Eventually(func() bool { return getNode(ctx, name).Spec.Unschedulable }).Should(BeTrue())
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status).To(Equal(quarantinedIncident.Status))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2ECordonAndTaint_ManualUncordon
	// fault-quarantine cancels the quarantine, and leaves the taints and the labels. Here the quarantine holds.
	It("cordons the node again, and keeps the taints and the labels of the quarantine, when someone uncordons it",
		func(ctx context.Context) {
			name := uniqueName("uncordon-left")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), fullRule()))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", false))
			s.settle(ctx, name)
			quarantinedIncident := getIncident(ctx, name)

			updateNode(ctx, name, uncordon)
			s.settle(ctx, name)

			expectNoRecord(ctx, quarantinedIncident)
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			expectFullQuarantine(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2ECordonAndTaint_ManualUntaint
	// fault-quarantine cancels the quarantine, and leaves the cordon and the labels. Here the stage taints the node again.
	It("taints the node again when someone removes a taint of the quarantine, and keeps the cordon and the labels",
		func(ctx context.Context) {
			name := uniqueName("untaint")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), fullRule()))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", false))
			s.settle(ctx, name)
			quarantinedIncident := getIncident(ctx, name)

			updateNode(ctx, name, removeTaint(xidTaintKey))
			s.settle(ctx, name)

			expectNoRecord(ctx, quarantinedIncident)
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			expectFullQuarantine(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenManuallyUncordoned
	// fault-quarantine cancels the quarantine and skips the validation. Here the quarantine holds, and the revalidation
	// stage validates the node after its failures (see its controller).
	It("keeps its taint, and cordons the node again, when someone uncordons it", func(ctx context.Context) {
		name := uniqueName("uncordon-tests")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		s.settle(ctx, name)
		quarantinedIncident := getIncident(ctx, name)

		updateNode(ctx, name, uncordon)
		s.settle(ctx, name)

		expectNoRecord(ctx, quarantinedIncident)
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/cancel_retry_test.go: TestE2E_UncordonAndUntaintInOneUpdate_EndsTheSession
	// fault-quarantine ends the session once. Here the stage applies the whole quarantine again in one Node update.
	It("cordons and taints the node again in one Node update when one update removes both", func(ctx context.Context) {
		name := uniqueName("uncordon-untaint")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		s.settle(ctx, name)
		quarantinedIncident := getIncident(ctx, name)

		nodeUpdates := countUpdates(ctx, getNode(ctx, name))
		updateNode(ctx, name, func(node *corev1.Node) {
			uncordon(node)
			removeTaint(xidTaintKey)(node)
		})
		s.settle(ctx, name)

		Expect(nodeUpdates()).To(Equal(2), "the update of the spec, and the repair")
		expectNoRecord(ctx, quarantinedIncident)
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
	})

	DescribeTable("is applied again by the first pass after a restart when someone changed the node while the stage was down",
		func(ctx context.Context, rule v1alpha1.QuarantineRule, change func(*corev1.Node), want []corev1.Taint) {
			// fault-quarantine cancels the quarantine at its start. Here the first pass applies the recorded
			// quarantine again.
			name := uniqueName("restart")
			earlier := newStage(ctx, quarantinePolicy(uniqueName("gpu"), rule))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", false))
			earlier.settle(ctx, name)
			quarantinedIncident := getIncident(ctx, name)

			updateNode(ctx, name, change)
			s := startStage(ctx)
			s.settle(ctx, name)

			expectNoRecord(ctx, quarantinedIncident)
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(want))
			if rule.Label != nil {
				Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))
			}
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_StaleAnnotationOnRestart_TaintsAndCordon
		Entry("a quarantine with taints, a cordon and a label", fullRule(), func(node *corev1.Node) {
			uncordon(node)
			removeTaint(xidTaintKey)(node)
			delete(node.Labels, faultLabelKey)
		}, []corev1.Taint{xidTaint}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_StaleAnnotationOnRestart_CordonOnly
		Entry("a quarantine with a cordon only", cordonRule("gpu-xid-errors", checkMatch("GpuXidError")), uncordon,
			[]corev1.Taint{}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_StaleAnnotationOnRestart_TaintsOnly
		Entry("a quarantine with a taint and a cordon", xidRule("gpu-xid-errors", checkMatch("GpuXidError")),
			func(node *corev1.Node) {
				uncordon(node)
				removeTaint(xidTaintKey)(node)
			}, []corev1.Taint{xidTaint}),
	)

	DescribeTable("holds while a failure is open after someone uncordons or untaints the node, until the release",
		func(ctx context.Context, change func(*corev1.Node)) {
			// fault-quarantine cancels the quarantine, and quarantines the node again only at a repeat of the fault.
			// Here the stage applies the quarantine again, and the quarantine holds until the release.
			name := uniqueName("held")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), fullRule()))
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)

			updateNode(ctx, name, change)
			s.settle(ctx, name)
			expectFullQuarantine(ctx, name)
			held := getNode(ctx, name)

			again := failure
			again.Message = "GpuXidError on gpu-0, reported again"
			setFailures(ctx, name, again)
			s.settle(ctx, name)
			Expect(getNode(ctx, name).ResourceVersion).To(Equal(held.ResourceVersion))
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			setFailures(ctx, name, resolvedFailure(again))
			s.recordNoValidation(ctx, name)
			s.settle(ctx, name)
			released := getNode(ctx, name)
			Expect(released.Spec.Unschedulable).To(BeFalse())
			Expect(released.Spec.Taints).To(BeEmpty())
			Expect(released.Labels).NotTo(HaveKey(faultLabelKey))
			expectReleased(ctx, name)

			setFailures(ctx, name, failure)
			s.settle(ctx, name)
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			expectFullQuarantine(ctx, name)
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_EndedBySomeoneElse_CancelsAndNeverQuarantinesUntilARepeat/uncordon
		Entry("after an uncordon", uncordon),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_EndedBySomeoneElse_CancelsAndNeverQuarantinesUntilARepeat/untaint
		Entry("after an untaint", removeTaint(xidTaintKey)),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/cancel_retry_test.go: TestE2E_NewFault_EndsTheEarlierSessionFirst
	// fault-quarantine ends the earlier session first. Here the quarantine holds, and the new failure joins it.
	It("holds after someone uncordons the node, and a new failure joins it", func(ctx context.Context) {
		name := uniqueName("new-failure")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
			withPriority(xidRule("xid-rule", fatalCheckMatch("GpuXidError")), 10)))
		createNode(ctx, name)
		gpu0 := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, gpu0)
		s.settle(ctx, name)
		recorded := getIncident(ctx, name).Status.Quarantine
		updateNode(ctx, name, uncordon)
		s.settle(ctx, name)

		setFailures(ctx, name, gpu0, checkFailure("GpuXidError", "gpu-1", true))
		s.settle(ctx, name)

		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine).To(Equal(recorded))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_LateCallbackAfterAJoin_StillCancelsTheSession/a fault on another GPU
	// fault-quarantine still cancels the session after the join. Here the pass applies the quarantine again, and the join
	// adds its taint.
	It("cordons the node again, and adds the taint of a failure that joins in the same pass", func(ctx context.Context) {
		name := uniqueName("repair-join")
		nicTaint := corev1.Taint{Key: "nvidia.com/nic-fault", Value: "true", Effect: corev1.TaintEffectNoSchedule}
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError")),
			v1alpha1.QuarantineRule{Name: "nic-fault", Match: checkMatch("NicFault"), Taint: &nicTaint}))
		createNode(ctx, name)
		xid := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, xid)
		s.settle(ctx, name)

		updateNode(ctx, name, uncordon)
		setFailures(ctx, name, xid, checkFailure("NicFault", "gpu-1", true))
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint, nicTaint))
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Taints).To(HaveLen(2))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterCancelRecord_CleansWithoutASecondRecord
	// fault-quarantine cleans up after the record of its cancel. Here a restart after a repair finds the node as the
	// record says.
	It("writes nothing after a restart that follows a repair", func(ctx context.Context) {
		name := uniqueName("after-repair")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		s.settle(ctx, name)
		updateNode(ctx, name, uncordon)
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())

		before := objectVersions(ctx, name)
		restarted := startStage(ctx)
		restarted.settle(ctx, name)

		Expect(objectVersions(ctx, name)).To(Equal(before))
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_ReCordonBeforeTheRecord_StillCancels
	// fault-quarantine cancels the quarantine. Here the pass compares the record with the Node, so the quarantine holds.
	It("holds, with no write, when someone uncordons the node and cordons it again before the pass",
		func(ctx context.Context) {
			name := uniqueName("recordon")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
			s.settle(ctx, name)

			updateNode(ctx, name, uncordon)
			updateNode(ctx, name, cordoned)
			before := objectVersions(ctx, name)
			s.settle(ctx, name)

			Expect(objectVersions(ctx, name)).To(Equal(before))
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		})

	DescribeTable("puts back a label of the quarantine that someone removes or changes",
		func(ctx context.Context, change func(*corev1.Node)) {
			name := uniqueName("label")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
				labelRule("label-only", checkMatch("LabelOnlyFault"), faultLabelKey, "active")))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("LabelOnlyFault", "gpu-0", true))
			s.settle(ctx, name)
			quarantinedIncident := getIncident(ctx, name)

			updateNode(ctx, name, change)
			s.settle(ctx, name)

			expectNoRecord(ctx, quarantinedIncident)
			Expect(getNode(ctx, name).Labels).To(HaveKeyWithValue(faultLabelKey, "active"))
		},
		Entry("a label that someone removes", func(node *corev1.Node) { delete(node.Labels, faultLabelKey) }),
		Entry("a label that someone changes", func(node *corev1.Node) { node.Labels[faultLabelKey] = "cleared" }),
	)

	It("gives a taint of the quarantine its value back when someone changes the value", func(ctx context.Context) {
		name := uniqueName("taint-value")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		s.settle(ctx, name)
		quarantinedIncident := getIncident(ctx, name)

		updateNode(ctx, name, func(node *corev1.Node) {
			for i := range node.Spec.Taints {
				if node.Spec.Taints[i].Key == xidTaintKey {
					node.Spec.Taints[i].Value = "changed"
				}
			}
		})
		s.settle(ctx, name)

		expectNoRecord(ctx, quarantinedIncident)
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))
	})

	It("applies the quarantine again while its release waits for the validation of the node", func(ctx context.Context) {
		name := uniqueName("paused")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), fullRule()))
		createNode(ctx, name)
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)
		s.settle(ctx, name)
		setFailures(ctx, name, resolvedFailure(failure))
		request := s.startValidation(ctx, name, "dcgm-diag-test")
		s.settle(ctx, name)
		paused := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused)
		Expect(quarantinedMessage(paused)).To(ContainSubstring(request))

		updateNode(ctx, name, func(node *corev1.Node) {
			uncordon(node)
			removeTaint(xidTaintKey)(node)
			delete(node.Labels, faultLabelKey)
		})
		s.settle(ctx, name)

		expectNoRecord(ctx, paused)
		expectFullQuarantine(ctx, name)
	})

	It("keeps at the release a cordon that the node had before the quarantine, also after an uncordon and a repair",
		func(ctx context.Context) {
			// The release removes only what the record says that the stage added. A cordon of the stage goes, as in
			// the specs above.
			name := uniqueName("pre-existing-repaired")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name, cordoned)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)
			Expect(getIncident(ctx, name).Status.Quarantine.CordonPreExisting).To(BeTrue())

			updateNode(ctx, name, uncordon)
			s.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue(), "the repair cordons the node again")

			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(node.Spec.Taints).To(BeEmpty())
			expectReleased(ctx, name)
		})

	It("does not apply the quarantine again in the pass that releases it", func(ctx context.Context) {
		name := uniqueName("release-uncordoned")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)
		s.settle(ctx, name)
		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)

		nodeUpdates := countUpdates(ctx, getNode(ctx, name))
		updateNode(ctx, name, uncordon)
		s.settle(ctx, name)

		Expect(nodeUpdates()).To(Equal(2), "the update of the spec, and the release")
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
	})
})

var _ = Describe("A quarantine whose Node is gone", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_NodeCreatedAgainBehindTheCache_QuarantinesWhenTheCacheCatchesUp
	It("waits with its finalizer while the Node is gone, and applies itself to a new Node with the name",
		func(ctx context.Context) {
			name := uniqueName("node-again")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
			s.settle(ctx, name)
			quarantinedIncident := getIncident(ctx, name)

			deleteNode(ctx, name)
			s.settle(ctx, name)
			expectNoRecord(ctx, quarantinedIncident)
			Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.QuarantineFinalizer))

			replacement := createNode(ctx, name)
			s.settle(ctx, name)

			expectNoRecord(ctx, quarantinedIncident)
			node := getNode(ctx, name)
			Expect(node.UID).To(Equal(replacement.UID))
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))
		})

	It("lets a deleted Incident go at once when its Node is gone", func(ctx context.Context) {
		// The deletion of the Incident now lifts the quarantine of a Node that exists, so the Node goes first.
		name := uniqueName("deleted-gone")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		s.settle(ctx, name)

		deleteNode(ctx, name)
		s.settle(ctx, name)
		quarantinedIncident := getIncident(ctx, name)
		Expect(quarantinedIncident.Finalizers).To(ContainElement(v1alpha1.QuarantineFinalizer))

		Expect(env.Client.Delete(ctx, quarantinedIncident)).To(Succeed())
		s.mustPass(ctx, name)

		Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{}))).
			To(BeTrue(), "one pass removes the finalizer, with no record")
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_NodeCreatedAgainBehindTheCache_QuarantinesWhenTheCacheCatchesUp
	// DROPPED: the quarantine no longer ends when its Node is deleted; the TTL controller will handle a deleted Node.
	PIt("ends when someone creates the Node again, and the open failures do not quarantine the new Node",
		func(ctx context.Context) {
			// fault-quarantine quarantines the new Node. Here the quarantine ends with the reason NodeDeleted, and stays
			// ended until no failure is open.
			name := uniqueName("created-again")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
			s.settle(ctx, name)

			deleteNode(ctx, name)
			createNode(ctx, name)
			s.settle(ctx, name)

			incident := expectQuarantined(ctx, name, metav1.ConditionFalse, reasonNodeDeleted)
			Expect(quarantinedMessage(incident)).To(Equal(
				"Someone created a new Node with the name of the node: the quarantine ends with no change to the new Node"))
			Expect(incident.Status.Quarantine).To(BeNil())
			Expect(incident.Finalizers).To(BeEmpty())
			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(node.Spec.Taints).To(BeEmpty())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_NodeCreatedAgainDuringAnUpdate_NeverChangesTheNewNode/the release
	// DROPPED: the quarantine no longer ends when its Node is deleted; the TTL controller will handle a deleted Node.
	PIt("leaves the Node that someone created again during the release with its own cordon", func(ctx context.Context) {
		name := uniqueName("release-replaced")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)
		s.settle(ctx, name)
		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)

		// The informers of the stage still hold the earlier Node when the release reads it.
		lagging := startStageWithNodeInformers(ctx, frozenInformers(ctx))
		deleteNode(ctx, name)
		createNode(ctx, name, cordoned)
		replacement := getNode(ctx, name)
		lagging.settle(ctx, name)

		// The quarantine ends with the reason NodeDeleted, and then with Unquarantined, because no failure is open.
		incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
		Expect(quarantinedMessage(incident)).To(Equal(
			"The failures of the node are resolved, after the Node of the quarantine was deleted"))
		Expect(incident.Status.Quarantine).To(BeNil())
		node := getNode(ctx, name)
		Expect(node.UID).To(Equal(replacement.UID))
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.ResourceVersion).To(Equal(replacement.ResourceVersion))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_NodeCreatedAgainDuringAnUpdate_NeverChangesTheNewNode/a join that changes only the annotation
	// DROPPED: the quarantine no longer ends when its Node is deleted; the TTL controller will handle a deleted Node.
	PIt("leaves the Node that someone created again when a failure joins while the informers lag",
		func(ctx context.Context) {
			name := uniqueName("join-replaced")
			nicTaint := corev1.Taint{Key: "nvidia.com/nic-fault", Value: "true", Effect: corev1.TaintEffectNoSchedule}
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError")),
				v1alpha1.QuarantineRule{Name: "nic-fault", Match: checkMatch("NicFault"), Taint: &nicTaint}))
			createNode(ctx, name)
			xid := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, xid)
			s.settle(ctx, name)

			lagging := startStageWithNodeInformers(ctx, frozenInformers(ctx))
			deleteNode(ctx, name)
			replacement := createNode(ctx, name)
			setFailures(ctx, name, xid, checkFailure("NicFault", "gpu-1", true))
			lagging.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.UID).To(Equal(replacement.UID))
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(node.Spec.Taints).To(BeEmpty())
			expectQuarantined(ctx, name, metav1.ConditionFalse, reasonNodeDeleted)
		})
})
