package nodequarantine

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The taint of a quarantine plan", func() {
	taint := &v1alpha1.QuarantineTaint{Key: "nvidia.com/gpu-xid-error", Value: "true",
		Effect: corev1.TaintEffectNoSchedule}
	planTaint := corev1.Taint{Key: taint.Key, Value: taint.Value, Effect: taint.Effect}
	operatorTaint := corev1.Taint{Key: taint.Key, Value: "owned-by-operator", Effect: corev1.TaintEffectNoSchedule}
	otherEffect := corev1.Taint{Key: taint.Key, Value: taint.Value, Effect: corev1.TaintEffectNoExecute}

	DescribeTable("is added only to a Node with no taint of its key and its effect",
		func(ctx context.Context, name string, onNode, want []corev1.Taint, added []string) {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.NodeSpec{Taints: onNode}}

			plan := &v1alpha1.QuarantinePlan{Taints: []v1alpha1.QuarantineTaint{*taint}}
			Expect(Apply(ctx, node, plan)).To(Equal(added))
			Expect(node.Spec.Taints).To(Equal(want))

			Expect(env.Client.Create(ctx, node)).To(Succeed())
			DeferCleanup(func(ctx context.Context) { Expect(env.Client.Delete(ctx, node)).To(Succeed()) })

			stored := &corev1.Node{}
			Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(node), stored)).To(Succeed())
			Expect(stored.Spec.Taints).To(ContainElements(want))
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/a taint the node does not have is applied as is
		Entry("a Node with no taint", "no-taint", nil, []corev1.Taint{planTaint},
			[]string{"taint nvidia.com/gpu-xid-error=true:NoSchedule"}),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/a taint already on the node with the same value is marked pre-existing
		Entry("a Node with the taint", "same-taint", []corev1.Taint{planTaint}, []corev1.Taint{planTaint},
			[]string(nil)),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/a taint already on the node with another value is dropped, not overwritten
		Entry("a Node with a taint of its key and its effect and another value", "other-value",
			[]corev1.Taint{operatorTaint}, []corev1.Taint{operatorTaint}, []string(nil)),
		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/the same key with another effect is a different taint and is applied
		Entry("a Node with a taint of its key and another effect", "other-effect", []corev1.Taint{otherEffect},
			[]corev1.Taint{otherEffect, planTaint}, []string{"taint nvidia.com/gpu-xid-error=true:NoSchedule"}),
	)
})
