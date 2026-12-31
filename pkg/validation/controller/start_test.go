package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// missingLabelCriterion is a readiness criterion that cannot be evaluated on a Node without its label.
var missingLabelCriterion = incidentv1alpha1.ReadinessCriterion{
	Name:       "missing-label",
	Expression: `node.metadata.labels["example.com/missing"] == "true"`,
}

var _ = Describe("The start of a ValidationRequest", func() {
	It("records Pending and the start time before it checks the nodes, keeps them while a readiness criterion "+
		"cannot be evaluated, and shows the error in Validated",
		func(ctx SpecContext) {
			harness := newHarness(ctx, runnerTest("basic"))
			harness.reconciler = NewReconciler(
				cached,
				informers,
				apiReader,
				harness.tests,
				harness.namespace,
				loadCriteria(missingLabelCriterion),
			)
			name, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequestFor(ctx, name, incidentv1alpha1.ValidationTriggerNewNode, []string{nodeName}, "basic")

			Expect(harness.reconcileOnce(ctx, name)).To(Succeed())

			pending := get(ctx, name)
			Expect(pending.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhasePending))
			Expect(pending.Status.StartTime).NotTo(BeNil())
			Expect(normalized(pending.Status).Conditions).To(Equal(
				validated(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, "The tests wait to start"),
			))

			Expect(harness.reconcileOnce(ctx, name)).To(MatchError(ContainSubstring("missing-label")))

			failed := get(ctx, name)
			Expect(failed.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhasePending))
			Expect(failed.Status.StartTime).To(Equal(pending.Status.StartTime))
			Expect(meta.FindStatusCondition(failed.Status.Conditions, incidentv1alpha1.ConditionValidated)).To(And(
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", incidentv1alpha1.ReasonInProgress),
				HaveField("Message", And(
					HavePrefix("The tests wait to start: failed to decide the status: "),
					ContainSubstring("missing-label"),
				)),
			), "the condition shows the error of the reconcile")
		},
	)
})
