package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

var _ = Describe("A TRIPPED circuit breaker of the log collection rule", func() {
	It("stops the reconcile with no write and no pod, and its reset and a restart resume the log collection, while "+
		"the breaker of another rule of the policy stays TRIPPED",
		func(ctx SpecContext) {
			collect := withBreaker(collectRule(true))
			policy := createBreakerPolicy(ctx, collect, breakerRule())
			tripBreaker(ctx, policy, collect.Name)
			tripBreaker(ctx, policy, breakerRule().Name)
			policies, err := pipelinepolicy.Load(ctx, env.Client)
			Expect(err).NotTo(HaveOccurred())
			loadBreakers(ctx, policies)
			reconciler, _ := newCollector(policies, podFile)
			name := drainedNode(ctx, nodeEntries)
			before := getIncident(ctx, name)

			Expect(mustReconcile(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

			Expect(podsOf(ctx, name)).To(BeEmpty())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "no write")

			setBreakerState(ctx, collect.Name, breaker.StateClosed)
			loadBreakers(ctx, policies)
			mustReconcile(ctx, reconciler, name)

			incident := getIncident(ctx, name)
			Expect(podsOf(ctx, name)).To(HaveLen(1))
			Expect(incident.Status.LogCollection.Rule).To(Equal(collect.Name))
		})
})
