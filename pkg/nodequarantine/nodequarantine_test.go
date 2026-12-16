package nodequarantine

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

var _ = Describe("The taints of a quarantine", func() {
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestApplyTaints_DeduplicatesByKeyAndEffect
	It("replace the value of a taint of the Node with their key and effect, drop its duplicates, and add the others",
		func(ctx context.Context) {
			added := metav1.Now()
			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "dedup-taints"},
				Spec: corev1.NodeSpec{Taints: []corev1.Taint{
					{Key: "shared", Value: "old", Effect: corev1.TaintEffectNoSchedule, TimeAdded: &added},
					{Key: "shared", Value: "duplicate", Effect: corev1.TaintEffectNoSchedule},
					{Key: "shared", Value: "keep", Effect: corev1.TaintEffectNoExecute},
					{Key: "untouched", Value: "value", Effect: corev1.TaintEffectPreferNoSchedule},
				}},
			}

			Expect(applyTaints(ctx, node, []v1alpha1.AppliedTaint{
				{Key: "shared", Value: "updated", Effect: corev1.TaintEffectNoSchedule},
				{Key: "shared", Value: "final", Effect: corev1.TaintEffectNoSchedule},
				{Key: "new", Value: "value", Effect: corev1.TaintEffectNoSchedule},
			}, node.Name)).To(Succeed())

			want := []corev1.Taint{
				{Key: "shared", Value: "final", Effect: corev1.TaintEffectNoSchedule, TimeAdded: &added},
				{Key: "shared", Value: "keep", Effect: corev1.TaintEffectNoExecute},
				{Key: "untouched", Value: "value", Effect: corev1.TaintEffectPreferNoSchedule},
				{Key: "new", Value: "value", Effect: corev1.TaintEffectNoSchedule},
			}
			Expect(node.Spec.Taints).To(Equal(want))

			// The API server accepts the taints: each key and effect is on the Node once.
			Expect(env.Client.Create(ctx, node)).To(Succeed())
			DeferCleanup(func(ctx context.Context) { Expect(env.Client.Delete(ctx, node)).To(Succeed()) })

			stored := &corev1.Node{}
			Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(node), stored)).To(Succeed())
			Expect(stored.Spec.Taints).To(ContainElements(want[1:]))
			Expect(stored.Spec.Taints).To(ContainElement(And(HaveField("Key", "shared"), HaveField("Value", "final"),
				HaveField("Effect", corev1.TaintEffectNoSchedule), HaveField("TimeAdded", Not(BeNil())))))
		})
})
