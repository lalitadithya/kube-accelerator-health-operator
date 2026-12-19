package ruleset

import (
	g "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

var _ = g.Describe("The metric of the errors of the rule sets", func() {
	g.It("starts at 0 for each compiled rule set, and counts each evaluation that fails", func() {
		evaluator := compileRuleSets([]testRuleSet{
			ruleSetAll("metrics-fails", 10, nodeFails),
			ruleSetAll("metrics-matches", 1, nodeMatches),
		})

		fails, matches := evaluationErrors.WithLabelValues("metrics-fails"),
			evaluationErrors.WithLabelValues("metrics-matches")
		Expect([]float64{testutil.ToFloat64(fails), testutil.ToFloat64(matches)}).To(Equal([]float64{0, 0}))

		_, _, err := first(evaluator, fullInput())
		expectEvaluationError(err, "metrics-fails")

		_, _, err = evaluator.Matching(fullInput(), nil)
		expectEvaluationError(err, "metrics-fails")

		Expect([]float64{testutil.ToFloat64(fails), testutil.ToFloat64(matches)}).To(Equal([]float64{2, 0}))
	})

	// The apiserver and the controller-manager serve other registries: each binary registers the metric.
	g.It("is in no registry until a binary registers it", func() {
		Expect(prometheus.DefaultRegisterer.Unregister(evaluationErrors)).To(BeFalse())
		Expect(ctrlmetrics.Registry.Unregister(evaluationErrors)).To(BeFalse())

		registry := prometheus.NewPedanticRegistry()
		Expect(registry.Register(Metrics()[0])).To(Succeed())
	})
})
