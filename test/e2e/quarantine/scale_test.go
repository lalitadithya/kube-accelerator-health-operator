//go:build e2e

package quarantine

import (
	"fmt"
	"math"
	"slices"
	"time"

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

// scalePercentage is the limit of the breaker of the spec, in percent of the nodes, as in the scale test of NVSentinel.
const scalePercentage = 40

// scalePolicy is basicMatchPolicy with the breaker of the scale test of NVSentinel: scalePercentage in 10 minutes.
func scalePolicy() *v1alpha1.PipelinePolicy {
	return withBreaker(basicMatchPolicy(), "e2e-scale", v1alpha1.CircuitBreaker{
		Window:                 &metav1.Duration{Duration: 10 * time.Minute},
		MaxQuarantinedInWindow: ptr.To(intstr.FromString(fmt.Sprintf("%d%%", scalePercentage))),
	})
}

var _ = Describe("Quarantine circuit breaker", Ordered, func() {
	var (
		policy    = scalePolicy()
		configMap = breaker.ConfigMapName(policy.Name, breakerName)

		nodes   []string
		limit   int
		blocked []string
	)

	BeforeAll(func(ctx SpecContext) {
		useBreakerState(ctx, configMap, breaker.StateClosed)

		all, err := f.Clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		Expect(err).NotTo(HaveOccurred())

		limit = int(math.Ceil(float64(len(all.Items)) * scalePercentage / 100))
		nodes = f.SelectNodes(ctx, framework.KWOK, limit+1)
		GinkgoWriter.Printf("The breaker trips after %d quarantines of %d nodes\n", limit, len(all.Items))

		f.UsePolicies(ctx, policy)
	})

	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Send unhealthy events to trigger circuit breaker
	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Circuit breaker trips after 40% of GPU nodes cordoned
	It("trips the breaker after it quarantines 40% of the nodes", func(ctx SpecContext) {
		incidents := make([]*framework.IncidentBuilder, 0, len(nodes))
		for _, node := range nodes {
			incidents = append(incidents, framework.NewIncident(node))
		}

		f.Report(ctx, incidents...)

		Eventually(ctx, func() (int, error) {
			found, err := cordoned(ctx, nodes)
			return len(found), err
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(BeNumerically(">=", limit))

		Eventually(ctx, func() (string, error) {
			return breakerState(ctx, configMap)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Remaining nodes blocked from cordoning by circuit breaker
	// NVSentinel: tests/fault_quarantine_test.go: TestCircuitBreakerCursorCreateSkipsAccumulatedEvents: reset CB with cursor=CREATE and verify accumulated event skipped
	It("keeps the other nodes out of quarantine", func(ctx SpecContext) {
		quarantined, err := cordoned(ctx, nodes)
		Expect(err).NotTo(HaveOccurred())

		Expect(quarantined).To(HaveLen(limit))

		blocked = nil

		for _, node := range nodes {
			if !slices.Contains(quarantined, node) {
				blocked = append(blocked, node)
			}
		}

		Expect(blocked).NotTo(BeEmpty())

		for _, node := range blocked {
			expectNotQuarantined(ctx, Default, node)
		}
	})

	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Reset circuit breaker and validate blocked nodes are not cordoned
	// NVSentinel: tests/fault_quarantine_test.go: TestCircuitBreakerCursorCreateSkipsAccumulatedEvents: verify new events ARE processed after cursor=CREATE reset
	It("quarantines the blocked nodes after a reset of the breaker", func(ctx SpecContext) {
		Expect(setBreakerState(ctx, configMap, breaker.StateClosed)).To(Succeed())
		Expect(f.RestartControllers(ctx, framework.ControllerManager)).To(Succeed())

		for _, node := range blocked {
			f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			expectQuarantined(ctx, Default, node)
		}

		Expect(breakerState(ctx, configMap)).To(Equal(string(breaker.StateClosed)))
	})

	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Send healthy events and validate cordoned nodes are uncordoned
	It("lifts the quarantine of each node when its failure ends, and its Incident goes",
		func(ctx SpecContext) {
			incidents := make([]*framework.IncidentBuilder, 0, len(nodes))
			for _, node := range nodes {
				incidents = append(incidents, framework.NewIncident(node).Resolved())
			}

			f.Report(ctx, incidents...)

			Eventually(ctx, func(g Gomega) {
				for _, node := range nodes {
					expectNotQuarantined(ctx, g, node)

					_, err := f.GetIncident(ctx, node)
					g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Incident of %s is not gone", node)
				}
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
		})
})
