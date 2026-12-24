package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
)

var _ = Describe("A TRIPPED circuit breaker of the policy of the drain rule", func() {
	It("pauses the drain with a condition that waits for the breaker, and a reset and a restart resume it",
		func(ctx SpecContext) {
			policy := createBreakerPolicy(ctx, drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}))
			tripBreaker(ctx, policy)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)

			Expect(mustPass(ctx, newDrainer(ctx, nil), node.Name)).To(Equal(reconcile.Result{}))

			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				breaker.WaitMessage,
			))
			Expect(drainSection(ctx, node.Name).Policy).To(Equal(policy.Name))

			setBreakerState(ctx, policy, breaker.StateClosed)
			mustPass(ctx, newDrainer(ctx, nil), node.Name)

			Expect(evicted(ctx, namespace, "app")).To(BeTrue())
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining the node",
			))
		})

	It("keeps the condition of a drain that ended, writes nothing and moves no new pod", func(ctx SpecContext) {
		policy := createBreakerPolicy(ctx, drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		createIncident(ctx, node.Name, nodeEntry(node.Name))
		quarantine(ctx, node)
		mustPass(ctx, newDrainer(ctx, nil), node.Name)
		ended := drainedOf(ctx, node.Name)
		Expect(ended).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, "Drained the node"))

		setBreakerState(ctx, policy, breaker.StateTripped)
		restarted := newDrainer(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "late", node.Name)
		before := getIncident(ctx, node.Name)

		Expect(mustPass(ctx, restarted, node.Name)).To(Equal(reconcile.Result{}))

		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(before.ResourceVersion), "no write")
		Expect(drainedOf(ctx, node.Name)).To(Equal(ended))
		Expect(evicted(ctx, namespace, "late")).To(BeFalse())
	})
})
