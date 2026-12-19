package breaker

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

var _ = Describe("The metrics of a breaker", func() {
	It("give its state, the utilization and the bound of its threshold, and the duration of a check",
		func(ctx SpecContext) {
			createNodes(ctx, 10)

			cfg := Config{Window: time.Minute, TripPercentage: 50, Policy: "spec-policy",
				Breaker: uniqueName("spec-breaker")}
			b := newBreaker(ctx, cfg)
			labels := prometheus.Labels{labelPolicy: cfg.Policy, labelBreaker: cfg.Breaker}

			state := func(s State) float64 {
				return testutil.ToFloat64(breakerState.WithLabelValues(cfg.Policy, cfg.Breaker, string(s)))
			}

			Expect([]float64{state(StateClosed), state(StateTripped)}).To(Equal([]float64{1, 0}))

			// 2 cordons use 2 of the threshold of 5 nodes: 50 percent of 10.
			for i := range 2 {
				b.AddCordonEvent(fmt.Sprintf("node%d", i))
			}

			Expect(b.IsTripped(ctx)).To(BeFalse())
			Expect(testutil.ToFloat64(breakerUtilization.With(labels))).To(Equal(0.4))
			Expect(testutil.ToFloat64(breakerThreshold.WithLabelValues(cfg.Policy, cfg.Breaker,
				string(boundPercentage)))).To(Equal(5.0))

			metric := &dto.Metric{}
			Expect(breakerCheckDuration.With(labels).(prometheus.Metric).Write(metric)).To(Succeed())
			Expect(metric.GetHistogram().GetSampleCount()).To(BeEquivalentTo(1))

			for i := 2; i < 5; i++ {
				b.AddCordonEvent(fmt.Sprintf("node%d", i))
			}

			Expect(b.IsTripped(ctx)).To(BeTrue())
			Expect([]float64{state(StateClosed), state(StateTripped)}).To(Equal([]float64{0, 1}))
		})

	// The apiserver also uses the package, and serves another registry: the controller-manager registers the metrics.
	It("are in no registry until a binary registers them", func() {
		registry := prometheus.NewPedanticRegistry()

		for _, metric := range Metrics() {
			Expect(ctrlmetrics.Registry.Unregister(metric)).To(BeFalse())
			Expect(registry.Register(metric)).To(Succeed())
		}
	})
})
