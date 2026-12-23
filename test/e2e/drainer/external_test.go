//go:build e2e

package drainer

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// NVSentinel: tests/node_drainer_custom_drain_test.go: TestNodeDrainerCustomDrain
var _ = Describe("A node whose pods an external drainer moves", Ordered, func() {
	const (
		externalPrefix = "e2e-external"
		evictPrefix    = "e2e-evict"
	)

	var (
		node, external, evict   string
		externalPods, evictPods []string
	)

	BeforeAll(func(ctx SpecContext) {
		external = f.CreateNamespace(ctx, externalPrefix)
		evict = f.CreateNamespace(ctx, evictPrefix)

		f.UsePolicies(ctx, drainerPolicy(quarantineRule(nil), drainRule(
			podPolicy(v1alpha1.DrainModeExternal, externalPrefix+"-*"),
			podPolicy(v1alpha1.DrainModeEvict, evictPrefix+"-*"),
		)))

		node = selectNode(ctx, framework.KWOK)

		externalPods = f.CreatePods(ctx, external, node, 2, framework.PodOptions{})
		evictPods = f.CreatePods(ctx, evict, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, external, externalPods)
		f.WaitForPodsRunning(ctx, evict, evictPods)
	})

	// NVSentinel: tests/node_drainer_custom_drain_test.go: TestNodeDrainerCustomDrain: custom drain completes when the DrainRequest is marked done
	It("gives the pods of the mode External to the drain plugin in a DrainRequest, evicts the other pods, and ends "+
		"the drain after the plugin moves its pods and completes the DrainRequest", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))

		By("the drainer creates one DrainRequest for the node, which the Incident controls")
		request := f.WaitForDrainRequest(ctx, node)
		Expect(request.Namespace).To(Equal(framework.Namespace))
		Expect(request.Spec.NodeName).To(Equal(node))
		Expect(request.Spec.CheckName).To(Equal(framework.DefaultReason))
		Expect(request.Spec.RecommendedAction).To(Equal(framework.DefaultAction))
		Expect(request.Spec.PodsToDrain).To(HaveKeyWithValue(external, ConsistOf(externalPods)))
		Expect(request.Spec.PodsToDrain).NotTo(HaveKey(evict))

		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(metav1.IsControlledBy(request, incident)).To(BeTrue())

		By("the drainer evicts the pods of the mode Evict, and waits for the plugin with its pods on the node")
		f.WaitForPodsDeleted(ctx, evict, evictPods)

		Eventually(ctx, func(g Gomega) {
			g.Expect(f.Condition(ctx, node, v1alpha1.ConditionDrained)).To(And(
				HaveField("Reason", v1alpha1.ReasonInProgress),
				HaveField("Message", "Waiting for the DrainRequest "+framework.Namespace+"/"+request.Name)))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
		consistentlyPodsStay(ctx, framework.NeverTimeout, map[string][]string{external: externalPods})

		By("the plugin moves its pods and completes the DrainRequest, and the drain ends")
		Expect(f.DeletePods(ctx, external, externalPods)).To(Succeed())
		f.WaitForPodsDeleted(ctx, external, externalPods)
		Expect(f.CompleteDrainRequest(ctx, request)).To(Succeed())

		condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded)
		Expect(condition.Message).To(Equal("Drained the node"))

		requests, err := f.DrainRequestsOfIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(requests).To(HaveLen(1), "the DrainRequest stays with its Incident")
	})
})
