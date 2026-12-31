package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

var _ = Describe("A TRIPPED circuit breaker of the remediation rule", func() {
	It("stops the reconcile with no write and no request, and its reset and a restart resume the remediation, while "+
		"the breaker of another rule of the policy stays TRIPPED",
		func(ctx SpecContext) {
			remediate := withBreaker(remediateRule("all", matchAll()))
			policy := createBreakerPolicy(ctx, remediate, breakerRule())
			tripBreaker(ctx, policy, remediate.Name)
			tripBreaker(ctx, policy, breakerRule().Name)
			policies, err := pipelinepolicy.Load(ctx, env.Client)
			Expect(err).NotTo(HaveOccurred())
			loadBreakers(ctx, policies)
			reconciler := newRemediation(policies, clock.RealClock{})
			name := drainedNode(ctx, rebootEntries)
			before := getIncident(ctx, name)

			Expect(mustReconcile(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

			Expect(remediationRequestsOf(ctx, name)).To(BeEmpty())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "no write")

			setBreakerState(ctx, remediate.Name, breaker.StateClosed)
			loadBreakers(ctx, policies)
			mustReconcile(ctx, reconciler, name)

			Expect(remediationRequestsOf(ctx, name)).To(HaveLen(1))
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Remediate: waiting for the RemediationRequest",
			))
			Expect(remediationStatus(ctx, name).Rule).To(Equal(remediate.Name))
		})
})
