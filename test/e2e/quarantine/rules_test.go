//go:build e2e

package quarantine

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/wrapperspb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// basicMatchTaint is the taint of basicMatchPolicy, as the taint of basic-matching-configmap.yaml.
var basicMatchTaint = corev1.Taint{
	Key:    "AggregatedNodeHealth",
	Value:  "False",
	Effect: corev1.TaintEffectNoSchedule,
}

// basicMatchPolicy is the policy of basic-matching-configmap.yaml: it cordons and taints a node for the default reason.
func basicMatchPolicy() *incidentv1alpha1.PipelinePolicy {
	return &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-basic-match"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "basic-match-rule",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.impact.exists(i, i.reason == '" + framework.DefaultReason + "')",
					}},
				},
				Quarantine: &incidentv1alpha1.QuarantineSection{
					Enabled: true,
					Cordon:  &incidentv1alpha1.Cordon{},
					Taint:   &basicMatchTaint,
				},
			}},
		},
	}
}

var _ = Describe("Quarantine rules", Ordered, func() {
	var nodeName string

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, basicMatchPolicy())
	})

	BeforeEach(func(ctx SpecContext) {
		nodeName = f.SelectNode(ctx, framework.KWOK)
	})

	// NVSentinel: tests/fault_quarantine_test.go: TestDontCordonIfEventDoesntMatchCELExpression
	It("drops a failure that no rule matches: no Incident and no quarantine, and an IncidentReport",
		func(ctx SpecContext) {
			unknownIncident := framework.NewIncident(nodeName).
				WithReason("UnknownCheck").
				WithMeasurement("run", wrapperspb.String(string(uuid.NewUUID())))
			f.Report(ctx, unknownIncident)

			_, err := f.GetIncident(ctx, nodeName)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Incident of %s: %v", nodeName, err)

			reports, err := f.Reports(ctx, unknownIncident)
			Expect(err).NotTo(HaveOccurred())
			Expect(reports).To(HaveLen(1))

			Consistently(ctx, func(g Gomega) {
				node, err := f.GetNode(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(node.Spec.Unschedulable).To(BeFalse())
				g.Expect(node.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())
		})

	It("quarantines a node for a failure that a rule matches, and lifts it when the failure ends",
		func(ctx SpecContext) {
			f.Report(ctx, framework.NewIncident(nodeName))

			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionQuarantined,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)

			node, err := f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(node.Spec.Taints).To(ContainElement(And(
				HaveField("Key", basicMatchTaint.Key),
				HaveField("Value", basicMatchTaint.Value),
				HaveField("Effect", basicMatchTaint.Effect),
			)))

			f.Report(ctx, framework.NewIncident(nodeName).Resolved())
			waitForRelease(ctx, nodeName)

			node, err = f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(node.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
		})
})
