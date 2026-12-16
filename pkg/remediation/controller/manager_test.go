package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
)

var _ = Describe("The remediation controller", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_e2e_test.go: TestFullReconcilerWithMockedMongoDB_E2E/CompleteFlow_WithEventLoop
	// The store lists each Incident when the controller starts, and a change of a RemediationRequest queues the
	// Incident that controls it, where fault-remediation reads a change stream and polls its maintenance CRs.
	It("remediates a drained node as the Incident and its RemediationRequest change", func(ctx SpecContext) {
		policies, _ := loadPolicies(ctx, remediateRule("all", matchAll()))
		name := drainedNode(ctx, rebootFailure)

		startManager(policies)

		Eventually(ctx, func(g Gomega) {
			g.Expect(remediationRequest(ctx, requests.Name(name))).NotTo(BeNil())
			g.Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
		}).Should(Succeed())

		// A failure that opens while the request runs waits for it, and gets no request of its own.
		setEntries(ctx, name, append(rebootFailure(name), degradedNode(name, "RESTART_VM"))...)
		Consistently(ctx, func(g Gomega) {
			g.Expect(requestsOf(ctx, name)).To(HaveLen(1))
			g.Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
		}).Should(Succeed())

		remediationSucceeded(ctx, requests.Name(name))
		Eventually(ctx, func(g Gomega) {
			g.Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
		}).Should(Succeed())

		// The end of the quarantine changes nothing for a remediation that ended.
		succeeded := remediatedOf(ctx, name)
		endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
		Consistently(ctx, func(g Gomega) {
			g.Expect(remediatedOf(ctx, name)).To(Equal(succeeded))
			g.Expect(requestsOf(ctx, name)).To(HaveLen(1))
		}).Should(Succeed())
	})
})
