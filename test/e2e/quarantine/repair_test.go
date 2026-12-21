//go:build e2e

package quarantine

import (
	"context"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// repairLabel is the label of the rule of repairPolicy. It has the test prefix, so the cleanup of the node removes it.
const repairLabel = framework.TestLabelPrefix + "quarantined"

// repairPolicy is a PipelinePolicy with the rule of basicMatchPolicy and a label.
func repairPolicy() *v1alpha1.PipelinePolicy {
	policy := basicMatchPolicy()
	policy.Name = "e2e-repair"

	rule := &policy.Spec.Rules[0]
	rule.Name = "repair-rule"
	rule.Quarantine.Label = &v1alpha1.QuarantineLabel{Key: repairLabel, Value: "true"}

	return policy
}

// expectFullQuarantine checks that the quarantine of repairPolicy holds the node, with its cordon, taint and label.
func expectFullQuarantine(ctx context.Context, g Gomega, node string) {
	expectQuarantined(ctx, g, node)

	n, err := f.GetNode(ctx, node)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(n.Labels).To(HaveKeyWithValue(repairLabel, "true"))
}

var _ = Describe("A quarantine that someone else changes on the node", Ordered, func() {
	var (
		node        string
		quarantined *metav1.Condition
		recorded    *v1alpha1.QuarantineStatus
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, []string{framework.Quarantine}, repairPolicy())

		node = f.SelectNode(ctx, framework.KWOK)
	})

	It("cordons, taints and labels the node for a failure", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Eventually(ctx, func(g Gomega) {
			expectFullQuarantine(ctx, g, node)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		quarantined = meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)
		recorded = incident.Status.Quarantine
	})

	It("puts back the taint and the label that someone removes, and changes no record", func(ctx SpecContext) {
		Expect(f.UpdateNode(ctx, node, func(n *corev1.Node) {
			n.Spec.Taints = slices.DeleteFunc(n.Spec.Taints, func(t corev1.Taint) bool {
				return t.Key == basicMatchTaint.Key
			})
			delete(n.Labels, repairLabel)
		})).To(Succeed())

		Eventually(ctx, func(g Gomega) {
			expectFullQuarantine(ctx, g, node)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
			Equal(quarantined))
		Expect(incident.Status.Quarantine).To(Equal(recorded))
	})

	It("lifts the whole quarantine when the failure ends, and the Incident goes", func(ctx SpecContext) {
		states := f.RecordStates(ctx, node)

		f.Report(ctx, framework.NewIncident(node).Resolved())

		lifted := states.WaitForDeletion(ctx)
		Expect(v1alpha1.ConditionReason(lifted.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
			Equal(v1alpha1.ReasonUnquarantined))

		n, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Spec.Unschedulable).To(BeFalse())
		Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
		Expect(n.Labels).NotTo(HaveKey(repairLabel))
	})
})

var _ = Describe("A quarantined node whose Incident someone deletes", Ordered, func() {
	var node string

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, []string{framework.Quarantine}, repairPolicy())

		node = f.SelectNode(ctx, framework.KWOK)
	})

	It("cordons, taints and labels the node for a failure", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Eventually(ctx, func(g Gomega) {
			expectFullQuarantine(ctx, g, node)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})

	It("keeps the whole quarantine on the node when the Incident goes while the failure is open",
		func(ctx SpecContext) {
			incident, err := f.GetIncident(ctx, node)
			Expect(err).NotTo(HaveOccurred())
			Expect(v1alpha1.IncidentResolved(&incident.Spec)).To(BeFalse())

			Expect(f.DeleteAndWait(ctx, incident)).To(Succeed())

			Consistently(ctx, func(g Gomega) {
				n, err := f.GetNode(ctx, node)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(n.Spec.Unschedulable).To(BeTrue(), "a deleted Incident leaves its node as it is")
				g.Expect(n.Spec.Taints).To(ContainElement(HaveField("Key", basicMatchTaint.Key)))
				g.Expect(n.Labels).To(HaveKeyWithValue(repairLabel, "true"))
			}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
		})
})
