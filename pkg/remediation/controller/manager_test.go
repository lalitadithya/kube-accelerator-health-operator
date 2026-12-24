package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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
})
