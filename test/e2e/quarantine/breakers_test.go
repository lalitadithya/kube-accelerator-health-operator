//go:build e2e

package quarantine

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// trippedPolicy is basicMatchPolicy with the default breaker of NVSentinel, whose limit one failure does not reach.
func trippedPolicy() *v1alpha1.PipelinePolicy {
	return withBreaker(basicMatchPolicy(), "e2e-tripped-breaker", v1alpha1.CircuitBreaker{
		MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%")),
	})
}

var _ = Describe("Quarantine circuit breaker that starts TRIPPED", Ordered, func() {
	var (
		node      string
		policy    = trippedPolicy()
		configMap = breaker.ConfigMapName(policy.Name, breakerName)
	)

	BeforeAll(func(ctx SpecContext) {
		useBreakerState(ctx, configMap, breaker.StateTripped)

		node = f.SelectNode(ctx, framework.KWOK)

		f.UsePolicies(ctx, []string{framework.Quarantine}, policy)

		f.Report(ctx, framework.NewIncident(node))

		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred(), "the apiserver writes the failure: the breaker is a part of the quarantine")
		Expect(v1alpha1.IncidentResolved(&incident.Spec)).To(BeFalse())
	})

	// NVSentinel: fault_quarantine_test.go: TestCircuitBreakerCursorCreateSkipsAccumulatedEvents: reset CB with cursor=CREATE and verify accumulated event skipped
	It("does not quarantine the node while the breaker is TRIPPED", func(ctx SpecContext) {
		Consistently(ctx, func(g Gomega) {
			expectNotQuarantined(ctx, g, node)
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())

		Expect(breakerState(ctx, configMap)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault_quarantine_test.go: TestCircuitBreakerCursorCreateSkipsAccumulatedEvents: verify new events ARE processed after cursor=CREATE reset
	It("quarantines the node after a reset of the breaker", func(ctx SpecContext) {
		Expect(setBreakerState(ctx, configMap, breaker.StateClosed)).To(Succeed())
		Expect(f.RestartControllers(ctx, framework.Quarantine)).To(Succeed())

		Eventually(ctx, func(g Gomega) {
			g.Expect(f.TryReport(ctx, framework.NewIncident(node))).To(Succeed())

			incident, err := f.GetIncident(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(v1alpha1.IncidentResolved(&incident.Spec)).To(BeFalse())
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		expectQuarantined(ctx, Default, node)
		Expect(breakerState(ctx, configMap)).To(Equal(string(breaker.StateClosed)))
	})
})
