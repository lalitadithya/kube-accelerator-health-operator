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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
)

var _ = Describe("A TRIPPED circuit breaker of the policy of the remediation rule", func() {
	It("pauses the remediation with a condition that waits for the breaker, and a reset and a restart resume it",
		func(ctx SpecContext) {
			policy := createBreakerPolicy(ctx, remediateRule("all", matchAll()))
			tripBreaker(ctx, policy)
			policies, err := pipelinepolicy.Load(ctx, env.Client)
			Expect(err).NotTo(HaveOccurred())
			loadBreakers(ctx, policies)
			reconciler := newRemediation(policies, clock.RealClock{})
			name := drainedNode(ctx, rebootEntries)

			Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

			Expect(remediationRequestsOf(ctx, name)).To(BeEmpty())
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				breaker.WaitMessage,
			))
			Expect(sectionOf(ctx, name).Policy).To(Equal(policy.Name))

			setBreakerState(ctx, policy, breaker.StateClosed)
			loadBreakers(ctx, policies)
			mustPass(ctx, reconciler, name)

			Expect(remediationRequestsOf(ctx, name)).To(HaveLen(1))
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Remediate: waiting for the RemediationRequest",
			), "the start of the ladder replaces the wait for the breaker")
		})

	It("keeps the condition of a remediation that ended, and writes nothing", func(ctx SpecContext) {
		policy := createBreakerPolicy(ctx, remediateRule("all", matchAll()))
		policies, err := pipelinepolicy.Load(ctx, env.Client)
		Expect(err).NotTo(HaveOccurred())
		loadBreakers(ctx, policies)
		name := drainedNode(ctx, rebootEntries)
		mustPass(ctx, newRemediation(policies, clock.RealClock{}), name)
		remediationSucceeded(ctx, remediationrequests.RequestName(name, nodeSelector(name), reboot, 1))
		reconciler := newRemediation(policies, afterCoolDown())
		mustPass(ctx, reconciler, name)
		ended := remediatedOf(ctx, name)
		Expect(ended).To(beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonFailed, "stayed open for the cool-down"))

		setBreakerState(ctx, policy, breaker.StateTripped)
		loadBreakers(ctx, policies)
		before := getIncident(ctx, name)

		Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "no write")
		Expect(remediatedOf(ctx, name)).To(Equal(ended))
	})
})
