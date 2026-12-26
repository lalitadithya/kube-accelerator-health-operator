package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

var _ = Describe("A TRIPPED circuit breaker of the policy of the log collection rule", func() {
	It("pauses the log collection with a condition that waits for the breaker, and a reset and a restart resume it",
		func(ctx SpecContext) {
			policy := createBreakerPolicy(ctx, collectRule(true))
			tripBreaker(ctx, policy)
			policies, err := pipelinepolicy.Load(ctx, env.Client)
			Expect(err).NotTo(HaveOccurred())
			loadBreakers(ctx, policies)
			reconciler, _ := newCollector(policies, podFile)
			name := drainedNode(ctx, nodeEntries)

			Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

			incident := getIncident(ctx, name)
			Expect(podsOf(ctx, name)).To(BeEmpty())
			Expect(logCollectedOf(incident)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				breaker.WaitMessage,
			))
			Expect(incident.Status.LogCollection.Policy).To(Equal(policy.Name))

			setBreakerState(ctx, policy, breaker.StateClosed)
			loadBreakers(ctx, policies)
			mustPass(ctx, reconciler, name)

			Expect(podsOf(ctx, name)).To(HaveLen(1))
		})

	It("keeps the condition of a log collection that ended, and writes nothing", func(ctx SpecContext) {
		policy := createBreakerPolicy(ctx, collectRule(true))
		policies, err := pipelinepolicy.Load(ctx, env.Client)
		Expect(err).NotTo(HaveOccurred())
		loadBreakers(ctx, policies)
		reconciler, _ := newCollector(policies, podFile)
		name := drainedNode(ctx, nodeEntries)
		mustPass(ctx, reconciler, name)
		podName := PodName(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)
		endPod(ctx, podName, corev1.PodSucceeded)
		syncPod(ctx, podName)
		mustPass(ctx, reconciler, name)
		ended := logCollectedOf(getIncident(ctx, name))
		Expect(ended).To(beCondition(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, "ended with the phase Succeeded"))

		setBreakerState(ctx, policy, breaker.StateTripped)
		loadBreakers(ctx, policies)
		before := getIncident(ctx, name)

		Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

		incident := getIncident(ctx, name)
		Expect(incident.ResourceVersion).To(Equal(before.ResourceVersion), "no write")
		Expect(logCollectedOf(incident)).To(Equal(ended))
	})
})
