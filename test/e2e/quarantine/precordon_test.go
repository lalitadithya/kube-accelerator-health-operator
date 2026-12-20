//go:build e2e

package quarantine

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// manualTaint is the taint that someone else puts on the node before the quarantine, as in NVSentinel.
var manualTaint = corev1.Taint{Key: "manual-taint", Value: "true", Effect: corev1.TaintEffectNoSchedule}

var _ = Describe("Quarantine of a node that is already cordoned", Ordered, func() {
	var node string

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, []string{framework.Quarantine}, basicMatchPolicy())

		node = f.SelectNode(ctx, framework.KWOK)

		Expect(f.UpdateNode(ctx, node, func(n *corev1.Node) {
			n.Spec.Unschedulable = true
			n.Spec.Taints = append(n.Spec.Taints, manualTaint)
		})).To(Succeed())
	})

	// NVSentinel: fault_quarantine_test.go: TestPreCordonedNodeHandling: FQ adds its taints to pre-cordoned node
	It("adds its taint to the node, and keeps the cordon and the taint of someone else", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))

		Eventually(ctx, func(g Gomega) {
			n, err := f.GetNode(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(n.Spec.Taints).To(ContainElement(HaveField("Key", basicMatchTaint.Key)))
			g.Expect(n.Spec.Taints).To(ContainElement(HaveField("Key", manualTaint.Key)))
			g.Expect(n.Spec.Unschedulable).To(BeTrue())
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})

	// NVSentinel: fault_quarantine_test.go: TestPreCordonedNodeHandling: FQ clears its taints on healthy event
	It("removes its taint and the cordon at the lift after the failure ends, also a cordon that was on the node "+
		"before",
		func(ctx SpecContext) {
			states := f.RecordStates(ctx, node)

			Expect(f.ResolveNode(ctx, node)).To(Succeed())

			lifted := states.WaitForDeletion(ctx)
			Expect(v1alpha1.ConditionReason(lifted.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				Equal(v1alpha1.ReasonUnquarantined))
			Expect(lifted.Status.Quarantine.Plan).To(HaveField("Operation", v1alpha1.QuarantineOperationUnquarantine))

			n, err := f.GetNode(ctx, node)
			Expect(err).NotTo(HaveOccurred())
			Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
			Expect(n.Spec.Taints).To(ContainElement(HaveField("Key", manualTaint.Key)))
			Expect(n.Spec.Unschedulable).To(BeFalse(), "the lift removes the cordon of the plan, also one from before")
		})
})
