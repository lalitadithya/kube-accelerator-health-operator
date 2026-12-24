//go:build e2e

package quarantine

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// manualTaint is the taint that someone else puts on the node before the quarantine.
var manualTaint = corev1.Taint{
	Key:    "manual-taint",
	Value:  "true",
	Effect: corev1.TaintEffectNoSchedule,
}

var _ = Describe("Quarantine of a node that is already cordoned", Ordered, func() {
	var nodeName string

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, basicMatchPolicy())

		nodeName = f.SelectNode(ctx, framework.KWOK)

		Expect(f.UpdateNode(ctx, nodeName, func(node *corev1.Node) {
			node.Spec.Unschedulable = true
			node.Spec.Taints = append(node.Spec.Taints, manualTaint)
		})).To(Succeed())
	})

	// NVSentinel: tests/fault_quarantine_test.go: TestPreCordonedNodeHandling: FQ adds its taints to pre-cordoned node
	It("adds its taint to the node, and keeps the cordon and the taint of someone else", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(nodeName))

		Eventually(ctx, func(g Gomega) {
			node, err := f.GetNode(ctx, nodeName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(node.Spec.Taints).To(ContainElement(HaveField("Key", basicMatchTaint.Key)))
			g.Expect(node.Spec.Taints).To(ContainElement(HaveField("Key", manualTaint.Key)))
			g.Expect(node.Spec.Unschedulable).To(BeTrue())
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Succeed())
	})

	// NVSentinel: tests/fault_quarantine_test.go: TestPreCordonedNodeHandling: FQ clears its taints on healthy event
	It("removes its taint and the cordon at the lift after the failure ends, also a cordon that was on the node before",
		func(ctx SpecContext) {
			states := f.RecordStates(ctx, nodeName)

			Expect(f.ResolveNode(ctx, nodeName)).To(Succeed())

			lifted := states.WaitForDeletion(ctx)
			quarantinedReason := incidentv1alpha1.ConditionReason(
				lifted.Status.Conditions,
				incidentv1alpha1.ConditionQuarantined,
			)
			Expect(quarantinedReason).To(Equal(incidentv1alpha1.ReasonUnquarantined))
			Expect(lifted.Status.Quarantine.Plan).To(HaveField("Operation", incidentv1alpha1.QuarantineOperationUnquarantine))

			node, err := f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
			Expect(node.Spec.Taints).To(ContainElement(HaveField("Key", manualTaint.Key)))
			Expect(node.Spec.Unschedulable).To(BeFalse(), "the lift removes the cordon of the plan, also one from before")
		})
})
