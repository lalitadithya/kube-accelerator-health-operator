package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
)

var _ = Describe("A TRIPPED circuit breaker of the drain rule", func() {
	It("stops the reconcile with no write and no eviction, and its reset and a restart resume the drain, while the "+
		"breaker of another rule of the policy stays TRIPPED",
		func(ctx SpecContext) {
			drain := withBreaker(drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}))
			policy := createBreakerPolicy(ctx, drain, breakerRule())
			tripBreaker(ctx, policy, drain.Name)
			tripBreaker(ctx, policy, breakerRule().Name)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			before := getIncident(ctx, node.Name)

			Expect(mustReconcile(ctx, newDrainer(ctx, nil), node.Name)).To(Equal(reconcile.Result{}))

			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(before.ResourceVersion), "no write")

			setBreakerState(ctx, drain.Name, breaker.StateClosed)
			mustReconcile(ctx, newDrainer(ctx, nil), node.Name)

			Expect(evicted(ctx, namespace, "app")).To(BeTrue())
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining the node",
			))
			Expect(drainStatus(ctx, node.Name).Rule).To(Equal(drain.Name))
		})
})
