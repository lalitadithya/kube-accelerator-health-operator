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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// scalePercentage is the limit of the breaker of the spec, in percent of the nodes.
const scalePercentage = 40

// scalePolicy is basicMatchPolicy with a breaker of scalePercentage in 10 minutes.
func scalePolicy() *incidentv1alpha1.PipelinePolicy {
	return withBreaker(basicMatchPolicy(), "e2e-scale", incidentv1alpha1.CircuitBreaker{
		Window:                 &metav1.Duration{Duration: 10 * time.Minute},
		MaxQuarantinedInWindow: ptr.To(intstr.FromString(fmt.Sprintf("%d%%", scalePercentage))),
	})
}

var _ = Describe("Quarantine circuit breaker", Ordered, func() {
	var (
		policy        = scalePolicy()
		configMapName = breaker.ConfigMapName(policy.Name, breakerName)

		nodeNames       []string
		quarantineLimit int
		blocked         []string
	)

	BeforeAll(func(ctx SpecContext) {
		useBreakerState(ctx, configMapName, breaker.StateClosed)

		nodes, err := f.Clientset.CoreV1().
			Nodes().
			List(ctx, metav1.ListOptions{})
		Expect(err).NotTo(HaveOccurred())

		quarantineLimit = int(math.Ceil(float64(len(nodes.Items)) * scalePercentage / 100))
		nodeNames = f.SelectNodes(ctx, framework.KWOK, quarantineLimit+1)
		GinkgoWriter.Printf("The breaker trips after %d quarantines of %d nodes\n", quarantineLimit, len(nodes.Items))

		f.UsePolicies(ctx, policy)
	})

	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Send unhealthy events to trigger circuit breaker
	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Circuit breaker trips after 40% of GPU nodes cordoned
	It("trips the breaker after it quarantines 40% of the nodes", func(ctx SpecContext) {
		incidents := make([]*framework.IncidentBuilder, 0, len(nodeNames))
		for _, nodeName := range nodeNames {
			incidents = append(incidents, framework.NewIncident(nodeName))
		}

		f.Report(ctx, incidents...)

		Eventually(ctx, func() (int, error) {
			cordonedNames, err := cordonedNodeNames(ctx, nodeNames)
			return len(cordonedNames), err
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(BeNumerically(">=", quarantineLimit))

		Eventually(ctx, func() (string, error) {
			return breakerState(ctx, configMapName)
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Remaining nodes blocked from cordoning by circuit breaker
	// NVSentinel: tests/fault_quarantine_test.go: TestCircuitBreakerCursorCreateSkipsAccumulatedEvents: reset CB with cursor=CREATE and verify accumulated event skipped
	It("keeps the other nodes out of quarantine", func(ctx SpecContext) {
		quarantined, err := cordonedNodeNames(ctx, nodeNames)
		Expect(err).NotTo(HaveOccurred())

		Expect(quarantined).To(HaveLen(quarantineLimit))

		blocked = nil

		for _, nodeName := range nodeNames {
			if !slices.Contains(quarantined, nodeName) {
				blocked = append(blocked, nodeName)
			}
		}

		Expect(blocked).NotTo(BeEmpty())

		for _, nodeName := range blocked {
			expectNotQuarantined(ctx, Default, nodeName)
		}
	})

	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Reset circuit breaker and validate blocked nodes are not cordoned
	// NVSentinel: tests/fault_quarantine_test.go: TestCircuitBreakerCursorCreateSkipsAccumulatedEvents: verify new events ARE processed after cursor=CREATE reset
	It("quarantines the blocked nodes after a reset of the breaker", func(ctx SpecContext) {
		Expect(setBreakerState(ctx, configMapName, breaker.StateClosed)).To(Succeed())
		Expect(f.RestartControllers(ctx, framework.ControllerManager)).To(Succeed())

		for _, nodeName := range blocked {
			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionQuarantined,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)
			expectQuarantined(ctx, Default, nodeName)
		}

		Expect(breakerState(ctx, configMapName)).To(Equal(string(breaker.StateClosed)))
	})

	// NVSentinel: tests/scale_test.go: TestScaleHealthEvents: Send healthy events and validate cordoned nodes are uncordoned
	It("lifts the quarantine of each node when its failure ends, and its Incident goes", func(ctx SpecContext) {
		incidents := make([]*framework.IncidentBuilder, 0, len(nodeNames))
		for _, nodeName := range nodeNames {
			incidents = append(incidents, framework.NewIncident(nodeName).Resolved())
		}

		f.Report(ctx, incidents...)

		Eventually(ctx, func(g Gomega) {
			for _, nodeName := range nodeNames {
				expectNotQuarantined(ctx, g, nodeName)

				_, err := f.GetIncident(ctx, nodeName)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Incident of %s is not gone", nodeName)
			}
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Succeed())
	})
})
