package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
)

var _ = Describe("The revalidation controller", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	// fault-quarantine reads a change stream, and the lifecycle-manager runs the request.
	It("revalidates a node as the Incident and its ValidationRequest change", func(ctx SpecContext) {
		tests := loadTests(ctx, testsRule("failed-nodes", incidentMatch("incident.type == 'NodeFailed'"), dcgmDiag))
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, rebootFailure(name)...)
		quarantine(ctx, name)

		startManager(tests)

		Eventually(ctx, func() []string { return keptTests(ctx, name) }).Should(Equal([]string{dcgmDiag}))

		drain(ctx, name)
		recordRemediation(ctx, name, v1alpha1.ReasonSucceeded)
		resolveAll(ctx, name)
		pauseQuarantine(ctx, name)

		Eventually(ctx, func(g Gomega) {
			g.Expect(validationRequest(ctx, requests.Name(name))).NotTo(BeNil())
			g.Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
		}).Should(Succeed())

		// Only the ValidationRequest changes: its watch queues the Incident that controls it.
		setValidationPhase(ctx, requests.Name(name), v1alpha1.ValidationPhaseSucceeded)

		Eventually(ctx, func(g Gomega) {
			g.Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"The node passed "+dcgmDiag))
		}).Should(Succeed())
	})
})
