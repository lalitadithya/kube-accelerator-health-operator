//go:build e2e

package quarantine

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// manualTaint is the taint that someone else puts on the node before the quarantine, as in NVSentinel.
var manualTaint = corev1.Taint{Key: "manual-taint", Value: "true", Effect: corev1.TaintEffectNoSchedule}

var _ = Describe("Quarantine of a node that is already cordoned", Ordered, func() {
	var node string

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, []string{framework.Quarantine}, basicMatchPolicy())

		// SelectNode registers the cleanup of the node. The cleanup also uncordons the node, and removes the manual
		// taint.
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

	// NVSentinel: fault_quarantine_test.go: TestPreCordonedNodeHandling: FQ annotations added
	It("records the quarantine, and the cordon that was on the node before it", func(ctx SpecContext) {
		// The status of the Incident holds what the quarantine annotations of the Node hold in NVSentinel.
		f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(incident.Status.Quarantine).NotTo(BeNil())
		Expect(incident.Status.Quarantine.Cordoned).To(BeTrue())
		Expect(incident.Status.Quarantine.CordonPreExisting).To(BeTrue())
		Expect(incident.Status.Quarantine.Taints).To(ContainElement(And(HaveField("Key", basicMatchTaint.Key),
			HaveField("PreExisting", BeFalse()))))
	})

	// NVSentinel: fault_quarantine_test.go: TestPreCordonedNodeHandling: FQ clears its taints on healthy event
	// The prototype differs on purpose: the policy has only a quarantine section, so the end of the failure pauses the
	// quarantine, and no release comes. The deletion of the Incident lifts the quarantine, as a release does.
	It("removes its taint at the lift after the failure ends, and keeps the cordon that was on the node before",
		func(ctx SpecContext) {
			// The record keeps the last version of the Incident.
			states := f.RecordStates(ctx, node)

			Expect(f.ResolveNode(ctx, node)).To(Succeed())
			liftAfterPause(ctx, node)

			// The lift updates the Node before it records the condition.
			lifted := states.WaitForDeletion(ctx)
			Expect(v1alpha1.ConditionReason(lifted.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				Equal(v1alpha1.ReasonUnquarantined))
			Expect(lifted.Status.Quarantine).To(BeNil())

			n, err := f.GetNode(ctx, node)
			Expect(err).NotTo(HaveOccurred())
			Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
			Expect(n.Spec.Taints).To(ContainElement(HaveField("Key", manualTaint.Key)))
			Expect(n.Spec.Unschedulable).To(BeTrue(), "the lift must keep the cordon that was on the node before")
		})
})
