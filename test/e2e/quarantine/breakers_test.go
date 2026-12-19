//go:build e2e

package quarantine

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// trippedPolicy is the PipelinePolicy of the spec of a breaker that starts TRIPPED. It has the rule of
// basicMatchPolicy, and a breaker with the limit of the default configuration of NVSentinel: 50% of the nodes in 5
// minutes. One failure does not reach the limit.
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
		// As in NVSentinel, the ConfigMap of the breaker has the state TRIPPED before the restart of the controller.
		// Thus the breaker starts TRIPPED.
		useBreakerState(ctx, configMap, breaker.StateTripped)

		node = f.SelectNode(ctx, framework.KWOK)

		f.UsePolicies(ctx, []string{framework.Quarantine}, policy)

		// The safeguards of the apiserver drop a failure while the breaker of its policy is TRIPPED: the node gets no
		// Incident. The apiserver is ready only after its informer has the state of the breaker.
		f.Report(ctx, framework.NewIncident(node))

		_, err := f.GetIncident(ctx, node)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Incident of %s: %v", node, err)
	})

	// NVSentinel: fault_quarantine_test.go: TestCircuitBreakerCursorCreateSkipsAccumulatedEvents: reset CB with cursor=CREATE and verify accumulated event skipped
	It("does not quarantine the node while the breaker is TRIPPED", func(ctx SpecContext) {
		// The stage does not support the cursor CREATE, which skips the failures of the trip at a reset. The spec keeps
		// only the check that the node gets no quarantine, before the reset.
		Consistently(ctx, func(g Gomega) {
			expectNotQuarantined(ctx, g, node)
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())

		Expect(breakerState(ctx, configMap)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault_quarantine_test.go: TestCircuitBreakerCursorCreateSkipsAccumulatedEvents: verify new events ARE processed after cursor=CREATE reset
	It("quarantines the node after a reset of the breaker", func(ctx SpecContext) {
		// NVSentinel resets the breaker with the cursor CREATE, and sends a new failure. The apiserver dropped the
		// failure of the trip, so the spec sends the failure again, as NVSentinel does. The informer of the apiserver
		// gets the reset a moment later, and a dropped report writes nothing: the spec sends it until the Incident has
		// it.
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
