//go:build e2e

package drainer

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// NVSentinel: tests/node_drainer_custom_drain_test.go: TestNodeDrainerCustomDrain
var _ = Describe("A node whose pods an external drainer moves", Ordered, func() {
	const (
		externalPrefix = "e2e-external"
		evictPrefix    = "e2e-evict"
	)

	var (
		nodeName          string
		externalNamespace string
		evictNamespace    string
		externalPods      []string
		evictPods         []string
	)

	BeforeAll(func(ctx SpecContext) {
		externalNamespace = f.CreateNamespace(ctx, externalPrefix)
		evictNamespace = f.CreateNamespace(ctx, evictPrefix)

		f.UsePolicies(ctx, drainerPolicy(quarantineRule(nil), drainRule(
			podPolicy(incidentv1alpha1.DrainModeExternal, externalPrefix+"-*"),
			podPolicy(incidentv1alpha1.DrainModeEvict, evictPrefix+"-*"),
		)))

		nodeName = selectNode(ctx, framework.KWOK)

		externalPods = f.CreatePods(ctx, externalNamespace, nodeName, 2, framework.PodOptions{})
		evictPods = f.CreatePods(ctx, evictNamespace, nodeName, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, externalNamespace, externalPods)
		f.WaitForPodsRunning(ctx, evictNamespace, evictPods)
	})

	// NVSentinel: tests/node_drainer_custom_drain_test.go: TestNodeDrainerCustomDrain: custom drain completes when the DrainRequest is marked done
	It("gives the pods of the mode External to the drain plugin in a DrainRequest, evicts the other pods, and ends "+
		"the drain after the plugin moves its pods and completes the DrainRequest",
		func(ctx SpecContext) {
			f.Report(ctx, framework.NewIncident(nodeName))

			By("the drainer creates one DrainRequest for the node, which the Incident controls")

			drainRequest := f.WaitForDrainRequest(ctx, nodeName)
			Expect(drainRequest.Namespace).To(Equal(framework.Namespace))
			Expect(drainRequest.Spec.NodeName).To(Equal(nodeName))
			Expect(drainRequest.Spec.CheckName).To(Equal(framework.DefaultReason))
			Expect(drainRequest.Spec.RecommendedAction).To(Equal(framework.DefaultAction))
			Expect(drainRequest.Spec.PodsToDrain).To(HaveKeyWithValue(externalNamespace, ConsistOf(externalPods)))
			Expect(drainRequest.Spec.PodsToDrain).NotTo(HaveKey(evictNamespace))

			incident, err := f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(metav1.IsControlledBy(drainRequest, incident)).To(BeTrue())

			By("the drainer evicts the pods of the mode Evict, and waits for the plugin with its pods on the node")
			f.WaitForPodsDeleted(ctx, evictNamespace, evictPods)

			waitMessage := "Waiting for the DrainRequest " + framework.Namespace + "/" + drainRequest.Name

			Eventually(ctx, func(g Gomega) {
				drained := f.Condition(ctx, nodeName, incidentv1alpha1.ConditionDrained)
				g.Expect(drained).To(And(HaveField("Reason", incidentv1alpha1.ReasonInProgress), HaveField("Message", waitMessage)))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())
			consistentlyPodsStay(ctx, framework.NeverTimeout, map[string][]string{externalNamespace: externalPods})

			By("the plugin moves its pods and completes the DrainRequest, and the drain ends")
			Expect(f.DeletePods(ctx, externalNamespace, externalPods)).To(Succeed())
			f.WaitForPodsDeleted(ctx, externalNamespace, externalPods)
			Expect(f.CompleteDrainRequest(ctx, drainRequest)).To(Succeed())

			condition := f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)
			Expect(condition.Message).To(Equal("Drained the node"))

			drainRequests, err := f.DrainRequestsOfIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(drainRequests).To(HaveLen(1), "the DrainRequest stays with its Incident")
		})
})
