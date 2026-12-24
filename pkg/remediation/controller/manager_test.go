package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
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

			requestName := remediationrequests.RequestName(name, nodeSelector(name), reboot)

			Eventually(ctx, func(g Gomega) {
				g.Expect(getRemediationRequest(ctx, requestName)).NotTo(BeNil())
				g.Expect(remediatedOf(ctx, name)).To(beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Remediate:",
				))
			}).Should(Succeed())

			remediationSucceeded(ctx, requestName)
			Eventually(ctx, func(g Gomega) {
				g.Expect(remediatedOf(ctx, name)).To(beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"CoolOff:",
				))
			}).Should(Succeed())
			planned := getIncident(ctx, name).Status.Remediation
			Expect(planned.Plan).NotTo(BeNil())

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
})
