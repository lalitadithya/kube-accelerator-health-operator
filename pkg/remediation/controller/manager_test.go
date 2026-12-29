package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

var _ = Describe("The remediation controller", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_e2e_test.go: TestFullReconcilerWithMockedMongoDB_E2E/CompleteFlow_WithEventLoop
	// NVSentinel: tests/cold_start_test.go: TestFaultRemediationColdStart
	// NVSentinel: tests/cold_start_test.go: TestFaultRemediationColdStart: FR processes missed event via cold-start query
	It("remediates a drained node, waits for its impacts to resolve, and records the end with the stored plan",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, remediateRule("all", matchAll()))
			name := drainedNode(ctx, rebootEntries)

			startManager(ctx, policies)

			requestName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)

			Eventually(ctx, func(g Gomega) {
				g.Expect(getRemediationRequest(ctx, requestName)).NotTo(BeNil())
				g.Expect(remediatedOf(ctx, name)).To(beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Remediate:",
				))
			}).Should(Succeed())
			planned := getIncident(ctx, name).Status.Remediation
			Expect(planned.Plan).NotTo(BeNil())

			remediationSucceeded(ctx, requestName)
			Consistently(ctx, func() *metav1.Condition { return remediatedOf(ctx, name) }).
				WithTimeout(time.Second).
				Should(HaveField("Reason", incidentv1alpha1.ReasonInProgress), "the CoolOff step waits for the impacts")

			resolveAll(ctx, name)
			Eventually(ctx, func(g Gomega) {
				incident := getIncident(ctx, name)
				g.Expect(meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionRemediated)).To(And(
					beCondition(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, "Remediated with no test"),
					HaveField("ObservedGeneration", planned.ObservedGeneration),
				))
				g.Expect(incident.Generation).To(BeNumerically(">", planned.ObservedGeneration))
				g.Expect(incident.Status.Remediation).To(Equal(planned), "with no new plan, the stored plan stays")
			}).Should(Succeed())
			Expect(remediationRequestsOf(ctx, name)).To(HaveLen(1))
		})

	It("takes the tests of a revalidation rule with no remediation section that reads a label of the Node, which the "+
		"cache keeps for that rule",
		func(ctx SpecContext) {
			revalidate := withTests(incidentv1alpha1.PipelineRule{
				Name:     "gpu-pool",
				Priority: 10,
				Match: incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{{
					Kind:       incidentv1alpha1.RuleKindNode,
					Expression: `"pool" in node.metadata.labels && node.metadata.labels["pool"] == "gpu"`,
				}}},
			}, gpuBurn)
			policies := loadPolicies(ctx, remediateRule("all", matchAll()), revalidate)
			name := drainedNode(ctx, rebootEntries)

			node := &corev1.Node{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())
			node.Labels = map[string]string{"pool": "gpu"}
			Expect(env.Client.Update(ctx, node)).To(Succeed())

			startManager(ctx, policies)

			Eventually(ctx, func(g Gomega) {
				section := getIncident(ctx, name).Status.Remediation
				g.Expect(section).NotTo(BeNil())
				g.Expect(section.Plan).To(HaveField("Tests", Equal([]string{gpuBurn})))
			}).Should(Succeed())
		})

	It("runs no pass for a status write of another stage, such as the drain", func(ctx SpecContext) {
		name := remediatingNode(ctx)

		before, err := testenv.SettledPasses(ctx, Name)
		Expect(err).NotTo(HaveOccurred())

		recordStage(ctx, name, drainStage, incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonSucceeded)

		Consistently(func() (float64, error) { return testenv.Passes(Name) }).
			WithTimeout(2 * time.Second).
			Should(Equal(before))
	})

	DescribeTable("runs a pass for a change of each field of the Incident that the remediation reads",
		func(ctx SpecContext, change func(ctx context.Context, name string)) {
			name := remediatingNode(ctx)

			before, err := testenv.SettledPasses(ctx, Name)
			Expect(err).NotTo(HaveOccurred())

			change(ctx, name)

			Eventually(func() (float64, error) { return testenv.Passes(Name) }).
				Should(BeNumerically(">", before))
		},
		Entry("a new generation", func(ctx context.Context, name string) {
			setEntries(ctx, name, nodeEntry(name, reboot), gpuEntry("GPU-0"))
		}),
		Entry("the delete", func(ctx context.Context, name string) {
			markDeleted(ctx, name)
		}),
		Entry("the condition LogCollected", func(ctx context.Context, name string) {
			recordStage(ctx, name, logCollectionStage, incidentv1alpha1.ConditionLogCollected, incidentv1alpha1.ReasonInProgress)
		}),
		Entry("its condition Remediated", func(ctx context.Context, name string) {
			incident := getIncident(ctx, name)
			condition := *meta.FindStatusCondition(incident.Status.Conditions, conditionType)
			condition.Message = "Changed by the spec"
			section := &incidentv1alpha1.IncidentStatus{Remediation: incident.Status.Remediation}
			applyStatus(ctx, incident, section, condition)
		}),
		Entry("its section", func(ctx context.Context, name string) {
			incident := getIncident(ctx, name)
			remediation := incident.Status.Remediation.DeepCopy()
			remediation.ObservedGeneration = 0
			section := &incidentv1alpha1.IncidentStatus{Remediation: remediation}
			applyStatus(ctx, incident, section, *meta.FindStatusCondition(incident.Status.Conditions, conditionType))
		}),
	)
})

// remediatingNode runs the controller on a drained node, and returns the name of the node while its reboot waits.
func remediatingNode(ctx context.Context) string {
	GinkgoHelper()

	policies := loadPolicies(ctx, remediateRule("all", matchAll()))
	name := drainedNode(ctx, rebootEntries)

	startManager(ctx, policies)

	Eventually(ctx, func(g Gomega) {
		g.Expect(remediatedOf(ctx, name)).To(beCondition(
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
			"Remediate:",
		))
	}).Should(Succeed())

	return name
}

// applyStatus applies section and condition to incident as the field manager of the remediation stage.
func applyStatus(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	section *incidentv1alpha1.IncidentStatus,
	condition metav1.Condition,
) {
	GinkgoHelper()

	_, err := stage.Record(ctx, env.Client, incident, Name, section, condition)
	Expect(err).NotTo(HaveOccurred())
}
