package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of a quarantine that someone else ends: step 1 of the pass of fault-quarantine. fault-quarantine cancels
// the session, removes its annotations, and leaves the taints and the labels that are left on the Node. Here the
// record of the cancel is the condition Quarantined False with the reason Cancelled, with no quarantine section, and
// the Node keeps what is left of the quarantine.

const (
	uncordonedMessage = "Someone else uncordoned the node: the quarantine is cancelled"
	untaintedMessage  = "Someone else removed a taint of the quarantine from the node: the quarantine is cancelled"
	resolvedAfterEnd  = "The failures of the node are resolved, after someone else ended the quarantine of the node"
)

// fullRule is the rule of the specs that cordons, taints and labels the node of a GpuXidError failure.
func fullRule() v1alpha1.QuarantineRule {
	rule := xidRule("gpu-xid-errors", checkMatch("GpuXidError"))
	rule.Label = &v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: "active"}

	return rule
}

// expectCancelled checks that the quarantine of the Incident was cancelled with the message.
func expectCancelled(ctx context.Context, name, message string) {
	GinkgoHelper()

	incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonCancelled)
	Expect(quarantinedMessage(incident)).To(Equal(message))
	Expect(incident.Status.Quarantine).To(BeNil())
	Expect(incident.Finalizers).NotTo(ContainElement(v1alpha1.QuarantineFinalizer))
}

var _ = Describe("A quarantine that someone else ends", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ManualUncordonWithCancellation
	It("is cancelled when someone uncordons the node", func(ctx context.Context) {
		name := uniqueName("uncordon")
		createPolicies(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", fatalCheckMatch("GpuXidError"))))
		runController()
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		Eventually(func() *metav1.Condition { return quarantined(ctx, name) }).Should(And(
			Not(BeNil()), HaveField("Reason", v1alpha1.ReasonSucceeded)))
		Eventually(func() bool { return getNode(ctx, name).Spec.Unschedulable }).Should(BeTrue())

		updateNode(ctx, name, uncordon)

		Eventually(func(g Gomega) {
			incident := getIncident(ctx, name)
			g.Expect(quarantinedMessage(incident)).To(Equal(uncordonedMessage))
			g.Expect(incident.Status.Quarantine).To(BeNil())
			g.Expect(incident.Finalizers).To(BeEmpty())
		}).Should(Succeed())
		expectCancelled(ctx, name, uncordonedMessage)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2ECordonAndTaint_ManualUncordon
	It("leaves the taints and the labels of the quarantine when someone uncordons the node", func(ctx context.Context) {
		name := uniqueName("uncordon-left")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), fullRule()))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", false))
		s.settle(ctx, name)

		updateNode(ctx, name, uncordon)
		s.settle(ctx, name)

		expectCancelled(ctx, name, uncordonedMessage)
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
		Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2ECordonAndTaint_ManualUntaint
	It("is cancelled when someone removes a taint, which drops its tests and leaves its cordon and its labels",
		func(ctx context.Context) {
			name := uniqueName("untaint")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), fullRule()),
				remediationPolicy(uniqueName("gpu"), testsRule("dcgm-diag", checkMatch("GpuXidError"), "dcgm-diag-test")))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", false))
			s.settle(ctx, name)
			Expect(getIncident(ctx, name).Status.Quarantine.Tests).To(ConsistOf("dcgm-diag-test"))

			updateNode(ctx, name, removeTaint(xidTaintKey))
			s.settle(ctx, name)

			expectCancelled(ctx, name, untaintedMessage)
			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(node.Spec.Taints).To(BeEmpty())
			Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenManuallyUncordoned
	It("drops the tests of the quarantine and leaves its taint when someone uncordons the node", func(ctx context.Context) {
		name := uniqueName("uncordon-tests")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))),
			remediationPolicy(uniqueName("gpu"), testsRule("dcgm-diag", checkMatch("GpuXidError"), "dcgm-diag-test")))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		s.settle(ctx, name)
		Expect(getIncident(ctx, name).Status.Quarantine.Tests).To(ConsistOf("dcgm-diag-test"))

		updateNode(ctx, name, uncordon)
		s.settle(ctx, name)

		expectCancelled(ctx, name, uncordonedMessage)
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/cancel_retry_test.go: TestE2E_UncordonAndUntaintInOneUpdate_EndsTheSession
	It("is cancelled once when one update uncordons and untaints the node", func(ctx context.Context) {
		name := uniqueName("uncordon-untaint")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		s.settle(ctx, name)

		count := countUpdates(ctx, getIncident(ctx, name))
		updateNode(ctx, name, func(node *corev1.Node) {
			uncordon(node)
			removeTaint(xidTaintKey)(node)
		})
		s.settle(ctx, name)

		expectCancelled(ctx, name, uncordonedMessage)
		Expect(count()).To(Equal(2), "the record of the cancel, and the removal of the finalizer")
	})

	DescribeTable("is cancelled by the first pass after a restart when someone changed the node while the stage was down",
		func(ctx context.Context, rule v1alpha1.QuarantineRule, change func(*corev1.Node), message string,
			left []corev1.Taint) {
			name := uniqueName("restart")
			policy := quarantinePolicy(uniqueName("gpu"), rule)
			earlier := newStage(ctx, policy)
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", false))
			earlier.settle(ctx, name)

			updateNode(ctx, name, change)
			s := startStage(ctx)
			s.settle(ctx, name)

			expectCancelled(ctx, name, message)
			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(taintsOf(node)).To(ConsistOf(left))
			if rule.Label != nil {
				Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))
			}
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_StaleAnnotationOnRestart_TaintsAndCordon
		Entry("a quarantine with taints, a cordon and a label", fullRule(), func(node *corev1.Node) {
			uncordon(node)
			removeTaint(xidTaintKey)(node)
		}, uncordonedMessage, []corev1.Taint{}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_StaleAnnotationOnRestart_CordonOnly
		Entry("a quarantine with a cordon only", cordonRule("gpu-xid-errors", checkMatch("GpuXidError")), uncordon,
			uncordonedMessage, []corev1.Taint{}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_StaleAnnotationOnRestart_TaintsOnly
		Entry("a quarantine with a taint and a cordon", xidRule("gpu-xid-errors", checkMatch("GpuXidError")),
			func(node *corev1.Node) {
				uncordon(node)
				removeTaint(xidTaintKey)(node)
			}, uncordonedMessage, []corev1.Taint{}),
	)

	DescribeTable("does not quarantine the node again for its open failures until the Incident is resolved",
		func(ctx context.Context, change func(*corev1.Node), message string) {
			// fault-quarantine quarantines the node again at the next report of a fault. An Incident keeps no
			// reports: the quarantine stays ended until the Incident is resolved (the condition Quarantined with the
			// reason Cancelled, and quarantineIncident).
			name := uniqueName("ended")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), fullRule()))
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)

			updateNode(ctx, name, change)
			s.settle(ctx, name)
			expectCancelled(ctx, name, message)
			left := getNode(ctx, name)

			again := failure
			again.Message = "GpuXidError on gpu-0, reported again"
			setFailures(ctx, name, again)
			s.settle(ctx, name)
			Expect(getNode(ctx, name).ResourceVersion).To(Equal(left.ResourceVersion))
			expectCancelled(ctx, name, message)

			setFailures(ctx, name, resolvedFailure(again))
			s.settle(ctx, name)
			incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
			Expect(quarantinedMessage(incident)).To(Equal(resolvedAfterEnd))
			Expect(getNode(ctx, name).ResourceVersion).To(Equal(left.ResourceVersion))

			setFailures(ctx, name, failure)
			s.settle(ctx, name)
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_EndedBySomeoneElse_CancelsAndNeverQuarantinesUntilARepeat/uncordon
		Entry("after an uncordon", uncordon, uncordonedMessage),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_EndedBySomeoneElse_CancelsAndNeverQuarantinesUntilARepeat/untaint
		Entry("after an untaint", removeTaint(xidTaintKey), untaintedMessage),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/cancel_retry_test.go: TestE2E_NewFault_EndsTheEarlierSessionFirst
	It("does not quarantine the node for a new failure until the Incident is resolved", func(ctx context.Context) {
		// fault-quarantine starts a new session for a new fault after the cancel. The quarantine of an Incident stays
		// ended until the Incident is resolved (the condition Quarantined with the reason Cancelled).
		name := uniqueName("new-failure")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
			withPriority(xidRule("xid-rule", fatalCheckMatch("GpuXidError")), 10)))
		createNode(ctx, name)
		gpu0 := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, gpu0)
		s.settle(ctx, name)
		updateNode(ctx, name, uncordon)
		s.settle(ctx, name)

		setFailures(ctx, name, gpu0, checkFailure("GpuXidError", "gpu-1", true))
		s.settle(ctx, name)

		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		expectCancelled(ctx, name, uncordonedMessage)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_LateCallbackAfterAJoin_StillCancelsTheSession/a fault on another GPU
	It("is cancelled when someone uncordons the node, also when a failure joins in the same pass", func(ctx context.Context) {
		name := uniqueName("cancel-join")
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

		expectCancelled(ctx, name, uncordonedMessage)
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterCancelRecord_CleansWithoutASecondRecord
	It("writes nothing after a restart that follows the cancel, and leaves a new cordon of the operator",
		func(ctx context.Context) {
			name := uniqueName("after-cancel")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
			s.settle(ctx, name)
			updateNode(ctx, name, uncordon)
			s.settle(ctx, name)
			expectCancelled(ctx, name, uncordonedMessage)

			updateNode(ctx, name, cordoned)
			before := objectVersions(ctx, name)
			restarted := startStage(ctx)
			restarted.settle(ctx, name)

			Expect(objectVersions(ctx, name)).To(Equal(before))
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			expectCancelled(ctx, name, uncordonedMessage)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_ReCordonBeforeTheRecord_StillCancels
	// BUG: the pass decides a cancel from the Node that it reads (manualChange and quarantineLost, cancel.go:27 and
	// cancel.go:90). The watch queues a pass when the Node loses its cordon (queueChangedNode), but nothing keeps that
	// loss: when someone cordons the node again before the pass, the quarantine goes on as if nobody had uncordoned
	// it. fault-quarantine keeps what its informer saw in its pending cancellations, and still cancels. Needed: keep
	// the uncordons and the untaints that the watch sees for an Incident until a pass records the cancel.
	PIt("is cancelled when someone uncordons the node and cordons it again before the pass", func(ctx context.Context) {
		name := uniqueName("recordon")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		s.settle(ctx, name)

		updateNode(ctx, name, uncordon)
		updateNode(ctx, name, cordoned)
		s.settle(ctx, name)

		expectCancelled(ctx, name, uncordonedMessage)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
	})
})

var _ = Describe("A quarantine whose Node is gone", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_NodeCreatedAgainBehindTheCache_QuarantinesWhenTheCacheCatchesUp
	It("ends when someone creates the Node again, and the open failures do not quarantine the new Node",
		func(ctx context.Context) {
			// fault-quarantine quarantines the new Node once the cache has it. The quarantine of the Incident ends
			// with the reason NodeDeleted, and, as after a cancel, the failures that are open do not quarantine the
			// node again until the Incident is resolved (the condition Quarantined with the reason NodeDeleted).
			name := uniqueName("created-again")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
			s.settle(ctx, name)

			deleteNode(ctx, name)
			createNode(ctx, name)
			s.settle(ctx, name)

			incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonNodeDeleted)
			Expect(quarantinedMessage(incident)).To(Equal(
				"Someone created a new Node with the name of the node: the quarantine ends with no change to the new Node"))
			Expect(incident.Status.Quarantine).To(BeNil())
			Expect(incident.Finalizers).To(BeEmpty())
			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(node.Spec.Taints).To(BeEmpty())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_NodeCreatedAgainDuringAnUpdate_NeverChangesTheNewNode/the release
	It("leaves the Node that someone created again during the release with its own cordon", func(ctx context.Context) {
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

		// The quarantine ends with the reason NodeDeleted, and then, as the Incident is resolved, Unquarantined.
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
	// BUG: when a pass changes the quarantine of a Node that it read from the informers, it reads the Node again from
	// the API server (quarantine.go:174-183), and does not check again that it is the Node of the quarantine
	// (nodeGone). The Node that someone created again with the name gets the recorded quarantine and the actions of
	// the failure that joins: UpdateNode checks the UID of the new Node (quarantine.go:216). The next pass records
	// NodeDeleted "with no change to the new Node", and the new Node keeps the cordon and the taints with no record.
	// Needed: check nodeGone on the Node of the live read, or give WithNodeUID the NodeUID of the quarantine.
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
			expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonNodeDeleted)
		})
})
