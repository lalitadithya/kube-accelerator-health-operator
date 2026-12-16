package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of the decisions of a pass that need no API server: the selection and the merge of the actions of the
// rule sets, and the parts of a quarantine that a Node lacks.

func nodeWithTaints(taints ...corev1.Taint) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}, Spec: corev1.NodeSpec{Taints: taints}}
}

func appliedTaint(key, value string, effect corev1.TaintEffect) v1alpha1.AppliedTaint {
	return v1alpha1.AppliedTaint{Key: key, Value: value, Effect: effect}
}

func preExisting(taint v1alpha1.AppliedTaint) v1alpha1.AppliedTaint {
	taint.PreExisting = true

	return taint
}

var _ = Describe("The decisions of a pass", func() {
	const (
		xidKey = "nvidia.com/gpu-xid-error"
		aKey   = "nvidia.com/a"
		bKey   = "nvidia.com/b"
	)

	noSchedule, noExecute := corev1.TaintEffectNoSchedule, corev1.TaintEffectNoExecute

	// NVSentinel: fault-quarantine/pkg/reconciler/label_selection_test.go: TestSelectRuleLabelUsesPriorityThenConfigurationOrder
	It("selects the label value of the highest priority, and for equal priorities of the later rule", func() {
		selected := map[string]selectedLabel{}
		label := func(value string) v1alpha1.QuarantineLabel {
			return v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: value}
		}

		selectRuleLabel(selected, label("first"), 10, 0)
		selectRuleLabel(selected, label("lower"), 5, 2)
		Expect(selected[faultLabelKey].Value).To(Equal("first"))

		selectRuleLabel(selected, label("higher"), 20, 1)
		Expect(selected[faultLabelKey].Value).To(Equal("higher"))

		selectRuleLabel(selected, label("later"), 20, 3)
		Expect(selected[faultLabelKey].Value).To(Equal("later"))
	})

	DescribeTable("reconciles the taints of the rules with the taints of the Node",
		func(node *corev1.Node, desired v1alpha1.AppliedTaint, want []v1alpha1.AppliedTaint) {
			Expect(reconcileTaintsWithNode(context.Background(), node, []v1alpha1.AppliedTaint{desired})).
				To(Equal(want))
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/a taint the node does not have is applied as is
		Entry("a taint that the Node does not have is applied as it is",
			nodeWithTaints(), appliedTaint(xidKey, "true", noSchedule),
			[]v1alpha1.AppliedTaint{appliedTaint(xidKey, "true", noSchedule)}),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/a taint already on the node with the same value is marked pre-existing
		Entry("a taint that the Node has with the same value is pre-existing",
			nodeWithTaints(corev1.Taint{Key: xidKey, Value: "true", Effect: noSchedule}),
			appliedTaint(xidKey, "true", noSchedule),
			[]v1alpha1.AppliedTaint{preExisting(appliedTaint(xidKey, "true", noSchedule))}),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/a taint already on the node with another value is dropped, not overwritten
		Entry("a taint that the Node has with another value is dropped",
			nodeWithTaints(corev1.Taint{Key: xidKey, Value: "owned-by-operator", Effect: noSchedule}),
			appliedTaint(xidKey, "true", noSchedule), []v1alpha1.AppliedTaint{}),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/the same key with another effect is a different taint and is applied
		Entry("a taint with the key of a taint of the Node and another effect is another taint",
			nodeWithTaints(corev1.Taint{Key: xidKey, Value: "true", Effect: noExecute}),
			appliedTaint(xidKey, "true", noSchedule),
			[]v1alpha1.AppliedTaint{appliedTaint(xidKey, "true", noSchedule)}),
	)

	DescribeTable("adds to a quarantine the taints that it does not have yet",
		func(node *corev1.Node, recorded []v1alpha1.AppliedTaint, desired v1alpha1.AppliedTaint,
			want []v1alpha1.AppliedTaint) {
			q := &v1alpha1.QuarantineStatus{Taints: recorded}

			Expect(sessionTaintsToAdd(context.Background(), node, q, []v1alpha1.AppliedTaint{desired})).To(Equal(want))
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestSessionTaintsToAdd/a taint the node does not have is added
		Entry("a taint that the Node does not have is added",
			nodeWithTaints(corev1.Taint{Key: aKey, Value: "true", Effect: noSchedule}),
			[]v1alpha1.AppliedTaint{appliedTaint(aKey, "true", noSchedule)}, appliedTaint(bKey, "true", noSchedule),
			[]v1alpha1.AppliedTaint{appliedTaint(bKey, "true", noSchedule)}),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestSessionTaintsToAdd/a taint the session records with the same key and effect is left as it is
		Entry("a taint whose key and effect the quarantine records is left as it is",
			nodeWithTaints(corev1.Taint{Key: aKey, Value: "true", Effect: noSchedule}),
			[]v1alpha1.AppliedTaint{appliedTaint(aKey, "true", noSchedule)}, appliedTaint(aKey, "other", noSchedule),
			[]v1alpha1.AppliedTaint{}),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestSessionTaintsToAdd/a taint already on the node with the same value is recorded as pre-existing
		Entry("a taint that the Node has with the same value is recorded as pre-existing",
			nodeWithTaints(corev1.Taint{Key: bKey, Value: "true", Effect: noSchedule}), nil,
			appliedTaint(bKey, "true", noSchedule),
			[]v1alpha1.AppliedTaint{preExisting(appliedTaint(bKey, "true", noSchedule))}),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestSessionTaintsToAdd/a taint already on the node with another value is skipped
		Entry("a taint that the Node has with another value is skipped",
			nodeWithTaints(corev1.Taint{Key: bKey, Value: "owned-by-someone-else", Effect: noSchedule}), nil,
			appliedTaint(bKey, "true", noSchedule), []v1alpha1.AppliedTaint{}),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestSessionTaintsToAdd/the same key with another effect is a different taint
		Entry("a taint with the key of a taint of the Node and another effect is added",
			nodeWithTaints(corev1.Taint{Key: bKey, Value: "true", Effect: noExecute}), nil,
			appliedTaint(bKey, "true", noSchedule), []v1alpha1.AppliedTaint{appliedTaint(bKey, "true", noSchedule)}),
	)

	DescribeTable("builds the update of a quarantine from the actions that the rules of a failure require",
		func(unschedulable bool, recorded *v1alpha1.QuarantineStatus, cordon bool, wantCordon, wantPreExisting bool) {
			node := nodeWithTaints()
			node.Spec.Unschedulable = unschedulable
			required := sessionActionUpdate{taints: []v1alpha1.AppliedTaint{appliedTaint(bKey, "true", noSchedule)},
				cordon: cordon}

			update := (&Reconciler{}).buildSessionActionUpdate(context.Background(), node, recorded, required)

			Expect(update.taints).To(Equal([]v1alpha1.AppliedTaint{appliedTaint(bKey, "true", noSchedule)}))
			Expect(update.cordon).To(Equal(wantCordon))
			Expect(update.cordonPreExisting).To(Equal(wantPreExisting))
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/the event's taint and cordon are added to a live session
		Entry("the taint and the cordon of a failure are added", false, &v1alpha1.QuarantineStatus{}, true, true, false),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/an event that does not require a cordon does not cordon the node
		Entry("a failure that needs no cordon adds no cordon", false, &v1alpha1.QuarantineStatus{}, false, false, false),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/a session that already records a cordon is not cordoned again
		Entry("a quarantine that has the cordon gets no cordon again", true, &v1alpha1.QuarantineStatus{Cordoned: true},
			true, false, false),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/a cordon that someone else applied is recorded as pre-existing
		// fault-quarantine records no cordon to apply. Here the quarantine has the cordon, and nodequarantine.Apply does
		// not change a cordoned Node.
		Entry("a cordon that someone else applied is recorded as pre-existing", true, &v1alpha1.QuarantineStatus{},
			true, true, true),
	)

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestMergeAppliedTaints_ReplacesValueByKeyAndEffect
	It("merges the taints of a quarantine by key and effect, and keeps the pre-existing flag", func() {
		merged := mergeAppliedTaints(
			[]v1alpha1.AppliedTaint{preExisting(appliedTaint("shared", "old", noSchedule)),
				appliedTaint("shared", "keep", noExecute)},
			[]v1alpha1.AppliedTaint{appliedTaint("shared", "new", noSchedule), appliedTaint("shared", "final", noSchedule)})

		Expect(merged).To(ConsistOf(preExisting(appliedTaint("shared", "final", noSchedule)),
			appliedTaint("shared", "keep", noExecute)))
	})

	DescribeTable("merges the labels of a quarantine by priority, and for equal priorities by order",
		func(existing, incoming, want []v1alpha1.AppliedLabel) {
			Expect(mergeAppliedLabels(existing, incoming)).To(ConsistOf(want))
		},
		// NVSentinel: fault-quarantine/pkg/informer/label_actions_test.go: TestMergeAppliedLabelsAnnotation/unions different keys
		Entry("labels with other keys are both kept",
			[]v1alpha1.AppliedLabel{{Key: "fault-a", Value: "active", Priority: 10}},
			[]v1alpha1.AppliedLabel{{Key: "fault-b", Value: "active", Priority: 5, Order: 1}},
			[]v1alpha1.AppliedLabel{{Key: "fault-a", Value: "active", Priority: 10},
				{Key: "fault-b", Value: "active", Priority: 5, Order: 1}}),
		// NVSentinel: fault-quarantine/pkg/informer/label_actions_test.go: TestMergeAppliedLabelsAnnotation/keeps higher existing priority for the same key
		Entry("a label of the quarantine with a higher priority stays",
			[]v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "critical", Priority: 10}},
			[]v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "degraded", Priority: 5, Order: 1}},
			[]v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "critical", Priority: 10}}),
		// NVSentinel: fault-quarantine/pkg/informer/label_actions_test.go: TestMergeAppliedLabelsAnnotation/accepts higher incoming priority for the same key
		Entry("a label with a higher priority replaces the label of the quarantine",
			[]v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "degraded", Priority: 5, Order: 1}},
			[]v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "critical", Priority: 10}},
			[]v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "critical", Priority: 10}}),
		// NVSentinel: fault-quarantine/pkg/informer/label_actions_test.go: TestMergeAppliedLabelsAnnotation/uses later configuration order at equal priority
		Entry("for equal priorities, the label of the later rule wins",
			[]v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "first", Priority: 10}},
			[]v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "later", Priority: 10, Order: 2}},
			[]v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "later", Priority: 10, Order: 2}}),
	)

	DescribeTable("finds the parts of a quarantine that the Node lacks",
		func(node *corev1.Node, want []string) {
			q := &v1alpha1.QuarantineStatus{Cordoned: true,
				Taints: []v1alpha1.AppliedTaint{appliedTaint(xidKey, "true", noSchedule)},
				Labels: []v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "active"}}}

			Expect(missingParts(node, q)).To(Equal(want))
		},
		Entry("a Node with the cordon, the taint and the label of the quarantine",
			withLabel(cordonedNodeWithTaints(corev1.Taint{Key: xidKey, Value: "true", Effect: noSchedule}), "active"),
			nil),
		Entry("a Node that someone uncordoned",
			withLabel(nodeWithTaints(corev1.Taint{Key: xidKey, Value: "true", Effect: noSchedule}), "active"),
			[]string{"cordon"}),
		Entry("a Node that lost the taint and the label", cordonedNodeWithTaints(),
			[]string{"taint " + xidKey + "=true:NoSchedule", "label " + faultLabelKey + "=active"}),
		Entry("a Node with the taint of the quarantine and another value",
			withLabel(cordonedNodeWithTaints(corev1.Taint{Key: xidKey, Value: "false", Effect: noSchedule}), "active"),
			[]string{"taint " + xidKey + "=true:NoSchedule"}),
		Entry("a Node with the key of the taint of the quarantine and another effect",
			withLabel(cordonedNodeWithTaints(corev1.Taint{Key: xidKey, Value: "true", Effect: noExecute}), "active"),
			[]string{"taint " + xidKey + "=true:NoSchedule"}),
		Entry("a Node with the label of the quarantine and another value",
			withLabel(cordonedNodeWithTaints(corev1.Taint{Key: xidKey, Value: "true", Effect: noSchedule}), "cleared"),
			[]string{"label " + faultLabelKey + "=active"}),
	)

	DescribeTable("queues a pass for a change of a Node that can need a repair of its quarantine",
		func(mutate func(*corev1.Node), queued bool) {
			oldNode := cordonedNodeWithTaints(corev1.Taint{Key: xidKey, Value: "true", Effect: noSchedule})
			oldNode.UID = "uid-1"
			oldNode.Labels = map[string]string{"example.com/pool": "a"}
			newNode := oldNode.DeepCopy()
			mutate(newNode)

			q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
			defer q.ShutDown()

			queueChangedNode(context.Background(), event.UpdateEvent{ObjectOld: oldNode, ObjectNew: newNode}, q)

			if queued {
				Expect(q.Len()).To(Equal(1))
			} else {
				Expect(q.Len()).To(BeZero())
			}
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_UIDOrQuarantineAnnotationChanges_QueuesThePass/same Node, no change
		Entry("the same Node with no change", func(*corev1.Node) {}, false),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_UIDOrQuarantineAnnotationChanges_QueuesThePass/same Node, other label
		// fault-quarantine queues no pass for another label. Here the pass applies a label of the quarantine again.
		Entry("the same Node with another value of a label", func(node *corev1.Node) {
			node.Labels["example.com/pool"] = "b"
		}, true),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_UIDOrQuarantineAnnotationChanges_QueuesThePass/same Node, quarantine annotation added
		// The Node has no quarantine annotation here. A change of the Node can need a repair of its quarantine when the
		// Node loses its cordon, a taint or a label.
		Entry("the same Node that lost its cordon", func(node *corev1.Node) { node.Spec.Unschedulable = false }, true),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_UIDOrQuarantineAnnotationChanges_QueuesThePass/same Node, quarantine annotation added
		Entry("the same Node that lost a taint", func(node *corev1.Node) { node.Spec.Taints = nil }, true),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_UIDOrQuarantineAnnotationChanges_QueuesThePass/Node created again
		Entry("a Node created again with the same name", func(node *corev1.Node) { node.UID = "uid-2" }, true),
		Entry("the same Node with another value of a taint", func(node *corev1.Node) {
			node.Spec.Taints[0].Value = "false"
		}, true),
		Entry("the same Node that lost a label", func(node *corev1.Node) { delete(node.Labels, "example.com/pool") },
			true),
		Entry("the same Node with a new label", func(node *corev1.Node) { node.Labels["example.com/new"] = "x" }, false),
		Entry("the same Node with a new taint", func(node *corev1.Node) {
			node.Spec.Taints = append(node.Spec.Taints, corev1.Taint{Key: aKey, Effect: noSchedule})
		}, false),
	)
})

func cordonedNodeWithTaints(taints ...corev1.Taint) *corev1.Node {
	node := nodeWithTaints(taints...)
	node.Spec.Unschedulable = true

	return node
}

// withLabel gives the node the label faultLabelKey with the value.
func withLabel(node *corev1.Node, value string) *corev1.Node {
	node.Labels = map[string]string{faultLabelKey: value}

	return node
}
