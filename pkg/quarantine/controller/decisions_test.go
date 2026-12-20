package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
)

// nodeWithTaints returns a Node with the taints.
func nodeWithTaints(taints ...corev1.Taint) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}, Spec: corev1.NodeSpec{Taints: taints}}
}

var _ = Describe("The decisions of a pass", func() {
	const xidKey = "nvidia.com/gpu-xid-error"

	noSchedule, noExecute := corev1.TaintEffectNoSchedule, corev1.TaintEffectNoExecute
	xidTaint := corev1.Taint{Key: xidKey, Value: "true", Effect: noSchedule}

	DescribeTable("adds to the Node the parts of the plan that it lacks",
		func(node *corev1.Node, cordon bool, want []string) {
			plan := &v1alpha1.QuarantinePlan{Operation: v1alpha1.QuarantineOperationQuarantine,
				Taints: []v1alpha1.QuarantineTaint{{Key: xidKey, Value: "true", Effect: noSchedule}},
				Labels: []v1alpha1.QuarantineLabel{{Key: faultLabelKey, Value: "active"}}}

			if cordon {
				plan.Cordon = &v1alpha1.Cordon{}
			}

			Expect(nodequarantine.Apply(context.Background(), node, plan)).To(Equal(want))
			Expect(nodequarantine.Apply(context.Background(), node, plan)).To(BeEmpty(), "the Node has the plan")
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/the event's taint and cordon are added to a live session
		Entry("the taint, the cordon and the label of a failure are added", nodeWithTaints(), true,
			[]string{"taint " + xidKey + "=true:NoSchedule", "cordon", "label " + faultLabelKey + "=active"}),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/an event that does not require a cordon does not cordon the node
		Entry("a failure that needs no cordon adds no cordon", nodeWithTaints(), false,
			[]string{"taint " + xidKey + "=true:NoSchedule", "label " + faultLabelKey + "=active"}),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/a session that already records a cordon is not cordoned again
		Entry("a Node with the cordon, the taint and the label of the plan gets nothing",
			withLabel(cordonedNodeWithTaints(xidTaint), "active"), true, []string(nil)),
		Entry("a Node that someone uncordoned gets the cordon", withLabel(nodeWithTaints(xidTaint), "active"), true,
			[]string{"cordon"}),
		Entry("a Node that lost the taint and the label gets them", cordonedNodeWithTaints(), true,
			[]string{"taint " + xidKey + "=true:NoSchedule", "label " + faultLabelKey + "=active"}),
		Entry("a Node with the taint of the plan and another value keeps its taint",
			withLabel(cordonedNodeWithTaints(corev1.Taint{Key: xidKey, Value: "false", Effect: noSchedule}), "active"),
			true, []string(nil)),
		Entry("a Node with the key of the taint of the plan and another effect gets the taint",
			withLabel(cordonedNodeWithTaints(corev1.Taint{Key: xidKey, Value: "true", Effect: noExecute}), "active"),
			true, []string{"taint " + xidKey + "=true:NoSchedule"}),
		Entry("a Node with the label of the plan and another value gets the value of the plan",
			withLabel(cordonedNodeWithTaints(xidTaint), "cleared"), true,
			[]string{"label " + faultLabelKey + "=active"}),
	)
})

// cordonedNodeWithTaints returns a cordoned Node with the taints.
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
