//go:build e2e

package quarantine

import (
	"fmt"
	"math"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

const (
	// scalePercentage is the limit of the breaker of the scale spec, in percent of the nodes, as in NVSentinel.
	scalePercentage = 40

	// scalePrefix is the prefix of the name of the namespace of the pods of the scale spec.
	scalePrefix = "e2e-scale-workloads"

	// podsPerNode is the number of pods on each KWOK node: one pod for each of the 8 GPUs of a node of NVSentinel.
	podsPerNode = 8

	// largeValue is the size of the annotation and of the environment variable of each pod, as in NVSentinel.
	largeValue = 30000

	// otherAgent reports the failure again to a node that the breaker keeps out of quarantine.
	otherAgent = "e2e-force-override"
)

// scalePolicy is the PipelinePolicy of the scale spec. It has the rule of basicMatchPolicy, and the breaker of the
// scale test of NVSentinel: it trips at scalePercentage of the nodes in 10 minutes.
func scalePolicy() *v1alpha1.PipelinePolicy {
	return withBreaker(basicMatchPolicy(), "e2e-scale", v1alpha1.CircuitBreaker{
		Window:                 &metav1.Duration{Duration: 10 * time.Minute},
		MaxQuarantinedInWindow: ptr.To(intstr.FromString(fmt.Sprintf("%d%%", scalePercentage))),
	})
}

var _ = Describe("Quarantine circuit breaker at scale", Ordered, func() {
	var (
		policy    = scalePolicy()
		configMap = breaker.ConfigMapName(policy.Name, breakerName)

		// namespace is the namespace of the pods of the scale spec.
		namespace string

		// nodes are the nodes that get a failure: one node more than the limit of the breaker.
		nodes []string
		// limit is the number of quarantines that trips the breaker.
		limit int
		// blocked are the nodes that the breaker keeps out of quarantine.
		blocked []string
	)

	BeforeAll(func(ctx SpecContext) {
		useBreakerState(ctx, configMap, breaker.StateClosed)

		namespace = f.CreateNamespace(ctx, scalePrefix, nil)

		// The breaker counts all the nodes of the cluster. The breaker of NVSentinel counts only the GPU nodes.
		all, err := f.Clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		Expect(err).NotTo(HaveOccurred())

		limit = int(math.Ceil(float64(len(all.Items)) * scalePercentage / 100))
		nodes = f.SelectNodes(ctx, framework.KWOK, limit+1)
		GinkgoWriter.Printf("The breaker trips after %d quarantines of %d nodes\n", limit, len(all.Items))

		f.UsePolicies(ctx, []string{framework.Quarantine}, policy)
	})

	// NVSentinel: scale_test.go: TestScaleHealthEvents: Create one pod per GPU on each node and wait for ready
	It("runs pods with large metadata on each KWOK node", func(ctx SpecContext) {
		// A KWOK node has no GPU, so the pods request none. The large annotation and environment variable load the API
		// server and the informers of the controllers.
		kwokNodes, err := f.Nodes(ctx, framework.KWOK)
		Expect(err).NotTo(HaveOccurred())

		value := randomString(largeValue)
		opts := framework.PodOptions{
			Annotations: map[string]string{"test.massive.annotation/config-1": value},
			Mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "MASSIVE_CONFIG_1", Value: value}}
			},
		}

		var pods []string
		for _, node := range kwokNodes {
			pods = append(pods, f.CreatePods(ctx, namespace, node, podsPerNode, opts)...)
		}

		f.WaitForPodsRunning(ctx, namespace, pods)
	})

	// NVSentinel: scale_test.go: TestScaleHealthEvents: Send unhealthy events to trigger circuit breaker
	It("reports a failure of each selected node", func(ctx SpecContext) {
		incidents := make([]*framework.IncidentBuilder, 0, len(nodes))
		for _, node := range nodes {
			incidents = append(incidents, framework.NewIncident(node))
		}

		f.Report(ctx, incidents...)
	})

	// NVSentinel: scale_test.go: TestScaleHealthEvents: Circuit breaker trips after 40% of GPU nodes cordoned
	It("trips the breaker after it quarantines 40% of the nodes", func(ctx SpecContext) {
		Eventually(ctx, func() (int, error) {
			found, err := cordoned(ctx, nodes)
			return len(found), err
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(BeNumerically(">=", limit))

		Eventually(ctx, func() (string, error) {
			return breakerState(ctx, configMap)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: scale_test.go: TestScaleHealthEvents: Remaining nodes blocked from cordoning by circuit breaker
	It("keeps the other nodes out of quarantine", func(ctx SpecContext) {
		quarantined, err := cordoned(ctx, nodes)
		Expect(err).NotTo(HaveOccurred())

		// The breaker checks the count before each quarantine. Thus it trips before the quarantine after the limit.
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

	// NVSentinel: scale_test.go: TestScaleHealthEvents: Force override also blocked when circuit breaker TRIPPED
	It("drops a new report of a blocked node while the breaker is TRIPPED, and keeps the node out of quarantine",
		func(ctx SpecContext) {
			// The stage has no force override. The spec reports the failure again, from another agent. The
			// safeguards of the apiserver drop it: the breaker of its only policy is TRIPPED. The apiserver gets
			// the state from its informer. After a restart, it is ready only with the state, so the drop does not
			// depend on the time of the watch.
			Expect(f.RestartControllers(ctx, framework.APIServer)).To(Succeed())

			node := blocked[0]
			f.Report(ctx, framework.NewIncident(node).WithAgent(otherAgent))

			incident, err := f.GetIncident(ctx, node)
			Expect(err).NotTo(HaveOccurred())
			Expect(incident.Spec.Incidents).NotTo(ContainElement(HaveField("Message", ContainSubstring(otherAgent))))

			Consistently(ctx, func(g Gomega) {
				expectNotQuarantined(ctx, g, node)
			}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())

			Expect(breakerState(ctx, configMap)).To(Equal(string(breaker.StateTripped)))
		})

	// NVSentinel: scale_test.go: TestScaleHealthEvents: Reset circuit breaker and validate blocked nodes are not cordoned
	It("quarantines the blocked nodes after a reset of the breaker", func(ctx SpecContext) {
		// NVSentinel resets the breaker with the cursor CREATE, which skips the failures of the trip. Thus its blocked
		// nodes get no cordon. The stage supports only the cursor RESUME: after the reset, it quarantines the blocked
		// nodes for their open failures.
		Expect(setBreakerState(ctx, configMap, breaker.StateClosed)).To(Succeed())
		Expect(f.RestartControllers(ctx, framework.Quarantine)).To(Succeed())

		for _, node := range blocked {
			f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			expectQuarantined(ctx, Default, node)
		}

		Expect(breakerState(ctx, configMap)).To(Equal(string(breaker.StateClosed)))
	})

	// NVSentinel: scale_test.go: TestScaleHealthEvents: Send healthy events and validate cordoned nodes are uncordoned
	// The prototype differs on purpose: the policy has only a quarantine section, so the end of each failure pauses its
	// quarantine, and no release comes. The deletion of each Incident lifts the quarantine.
	It("lifts the quarantine of each node at the deletion of its Incident after its failure ends",
		func(ctx SpecContext) {
			incidents := make([]*framework.IncidentBuilder, 0, len(nodes))
			for _, node := range nodes {
				incidents = append(incidents, framework.NewIncident(node).Resolved())
			}

			f.Report(ctx, incidents...)

			for _, node := range nodes {
				waitForPause(ctx, node)
			}

			for _, node := range nodes {
				incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}}
				Expect(f.Client.Delete(ctx, incident)).To(Succeed())
			}

			Eventually(ctx, func(g Gomega) {
				for _, node := range nodes {
					expectNotQuarantined(ctx, g, node)

					_, err := f.GetIncident(ctx, node)
					g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Incident of %s is not gone", node)
				}
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
		})
})
