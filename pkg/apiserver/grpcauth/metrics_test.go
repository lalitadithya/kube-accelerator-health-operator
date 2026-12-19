package grpcauth

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/testutil"
)

// counterOf returns the value of a counter of the package.
func counterOf(counter metrics.CounterMetric) float64 {
	GinkgoHelper()

	value, err := testutil.GetCounterMetricValue(counter)
	Expect(err).NotTo(HaveOccurred())

	return value
}

// The specs read the counters before and after their requests: the specs of the suite share the counters.
var _ = Describe("The metrics of the authentication and of the authorization", func() {
	BeforeEach(RegisterMetrics)

	It("count the refusals of the authentication by reason, and the reads of the cache of the verdicts", func(
		ctx SpecContext) {
		validator, err := NewValidator(env.Clientset, audience)
		Expect(err).NotTo(HaveOccurred())

		interceptor := NewUnaryServerInterceptor(validator, nil)
		authenticate := func(header string) error {
			callCtx := context.Context(ctx)
			if header != "" {
				callCtx = withToken(ctx, header)
			}

			_, err := interceptor(callCtx, "request", &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
				return nil, nil
			})

			return err
		}

		missing, malformed, invalid := authRefusals.WithLabelValues(reasonMissing),
			authRefusals.WithLabelValues(reasonMalformed), authRefusals.WithLabelValues(reasonInvalid)
		hits, misses := tokenCacheRequests.WithLabelValues(cacheHit), tokenCacheRequests.WithLabelValues(cacheMiss)
		before := []float64{counterOf(missing), counterOf(malformed), counterOf(invalid), counterOf(hits),
			counterOf(misses)}

		Expect(authenticate("")).NotTo(Succeed())
		Expect(authenticate("Basic dXNlcjpwYXNzd29yZA==")).NotTo(Succeed())
		Expect(authenticate("Bearer not-a-token")).NotTo(Succeed())

		// The second request of a token finds the verdict in the cache.
		token, _, _ := podToken(ctx, audience)
		Expect(authenticate("Bearer " + token)).To(Succeed())
		Expect(authenticate("Bearer " + token)).To(Succeed())

		Expect([]float64{counterOf(missing), counterOf(malformed), counterOf(invalid), counterOf(hits),
			counterOf(misses)}).To(Equal([]float64{before[0] + 1, before[1] + 1, before[2] + 1, before[3] + 1,
			before[4] + 2}))
	})

	It("count the authorized requests by scope, and the refusals of the authorization by reason",
		func(ctx SpecContext) {
			nodeLocal, mismatch, unbound := authDecisions.WithLabelValues(scopeNodeLocal),
				authRefusals.WithLabelValues(reasonNodeMismatch), authRefusals.WithLabelValues(reasonUnboundToken)
			before := []float64{counterOf(nodeLocal), counterOf(mismatch), counterOf(unbound)}

			token, node, _ := podToken(ctx, audience)
			Expect(report(ctx, token, nil, node.Name)).To(Equal(1))

			_, err := report(ctx, token, nil, "node-b")
			Expect(err).To(HaveOccurred())

			unboundToken, _ := boundToken(ctx, false, false, audience)
			_, err = report(ctx, unboundToken, nil, "node-a")
			Expect(err).To(HaveOccurred())

			Expect([]float64{counterOf(nodeLocal), counterOf(mismatch), counterOf(unbound)}).To(Equal([]float64{
				before[0] + 1, before[1] + 1, before[2] + 1}))
		})
})
