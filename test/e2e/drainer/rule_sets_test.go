//go:build e2e

package drainer

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// drainStopLabel is the label of the quarantine that the stop rule matches.
const drainStopLabel = framework.TestLabelPrefix + "drain-stop"

// stopRuleName is the name of the rule that stops the drain.
const stopRuleName = "drain-stop"

// NVSentinel: tests/node_drainer_rule_sets_test.go: TestNodeDrainerStopRuleSet
var _ = Describe("A stop rule set", Ordered, func() {
	const prefix = "e2e-drain-stop"

	var (
		nodeName  string
		namespace string
		pods      []string
	)

	BeforeAll(func(ctx SpecContext) {
		namespace = f.CreateNamespace(ctx, prefix)

		quarantineLabelRule := withRemediation(quarantineRule(&incidentv1alpha1.QuarantineLabel{
			Key:   drainStopLabel,
			Value: "true",
		}))
		stopRule := incidentv1alpha1.PipelineRule{
			Name:     stopRuleName,
			Priority: 100,
			Match:    nodeLabelMatch(drainStopLabel, "true"),
			Drain:    &incidentv1alpha1.DrainSection{Enabled: false},
		}
		podPoliciesRule := drainRule(
			podPolicy(incidentv1alpha1.DrainModeEvict, prefix+"-*"),
			podPolicy(incidentv1alpha1.DrainModeWaitForCompletion),
		)
		f.UsePolicies(ctx, drainerPolicy(quarantineLabelRule, stopRule, podPoliciesRule))

		nodeName = selectNode(ctx, framework.KWOK)

		pods = f.CreatePods(ctx, namespace, nodeName, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)
	})

	// NVSentinel: tests/node_drainer_rule_sets_test.go: TestNodeDrainerStopRuleSet: a node that fault-quarantine labels is drain-stopped and keeps its pods
	It("stops the drain of a node that the quarantine labels, and the node keeps its pods", func(ctx SpecContext) {
		node, err := f.GetNode(ctx, nodeName)
		Expect(err).NotTo(HaveOccurred())
		Expect(node.Labels).NotTo(HaveKey(drainStopLabel), "the quarantine must add the label, not the test")

		f.Report(ctx, framework.NewIncident(nodeName))

		Eventually(ctx, func(g Gomega) {
			node, err := f.GetNode(ctx, nodeName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(node.Spec.Unschedulable).To(BeTrue())
			g.Expect(node.Labels).To(HaveKeyWithValue(drainStopLabel, "true"))
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Succeed())

		Consistently(ctx, func(g Gomega) {
			for _, name := range pods {
				pod, err := f.GetPod(ctx, namespace, name)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pod.DeletionTimestamp).To(BeNil())
			}

			remediationRequests, err := f.RemediationRequestsOfIncident(ctx, nodeName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(remediationRequests).To(BeEmpty(), "a node with a stopped drain must not get a RemediationRequest")
		}).
			WithTimeout(framework.NeverTimeout).
			WithPolling(framework.Interval).
			Should(Succeed())

		incident, err := f.GetIncident(ctx, nodeName)
		Expect(err).NotTo(HaveOccurred())
		Expect(meta.IsStatusConditionTrue(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(BeTrue())

		drained := f.Condition(ctx, nodeName, incidentv1alpha1.ConditionDrained)
		Expect(drained).To(BeNil(), "a stopped drain writes no condition")
		Expect(incident.Status.Drain).To(BeNil(), "a stopped drain writes no section")

		remediated := f.Condition(ctx, nodeName, incidentv1alpha1.ConditionRemediated)
		Expect(remediated).To(BeNil())

		expectPodsRunning(ctx, namespace, pods...)
	})
})
