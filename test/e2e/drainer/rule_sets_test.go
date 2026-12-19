//go:build e2e

package drainer

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// drainStopLabel is the label that the quarantine adds to the node. The rule that stops the drain matches it. It is
// the label e2e.nvsentinel.nvidia.com/drain-stop of NVSentinel.
const drainStopLabel = framework.TestLabelPrefix + "drain-stop"

// stopRuleName is the name of the rule that stops the drain, as the rule set e2e-drain-stop in nd-stop-rule-set.yaml
// of NVSentinel.
const stopRuleName = "drain-stop"

// NVSentinel: node_drainer_rule_sets_test.go: TestNodeDrainerStopRuleSet
var _ = Describe("A stop rule set", Ordered, func() {
	// prefix starts the name of the namespace of the pods. The pod policy selects the namespace with the pattern
	// `<prefix>-*`.
	const prefix = "e2e-drain-stop"

	var (
		node, namespace string
		pods            []string
	)

	BeforeAll(func(ctx SpecContext) {
		namespace = f.CreateNamespace(ctx, prefix, nil)

		// The quarantine adds the label, as fq-drain-stop-label.yaml does. The drain section with `enabled: false`
		// stops the drain, as the rule set with drain.stop in nd-stop-rule-set.yaml does. Its priority is higher than
		// the priority of the rule that drains the node. The remediation section of the rule of the failures would
		// remediate the node after a drain.
		f.UsePolicies(ctx, policyControllers, drainerPolicy(
			withRemediation(quarantineRule(&v1alpha1.QuarantineLabel{Key: drainStopLabel, Value: "true"})),
			v1alpha1.PipelineRule{Name: stopRuleName, Priority: 100, Match: nodeLabelMatch(drainStopLabel, "true"),
				Drain: &v1alpha1.DrainSection{Enabled: false}},
			drainRule(podPolicy(v1alpha1.DrainModeEvict, prefix+"-*"), podPolicy(v1alpha1.DrainModeWaitForCompletion)),
		))

		node = selectNode(ctx, framework.KWOK)

		pods = f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)
	})

	// NVSentinel: node_drainer_rule_sets_test.go: TestNodeDrainerStopRuleSet: a node that fault-quarantine labels is drain-stopped and keeps its pods
	It("stops the drain of a node that the quarantine labels, and the node keeps its pods", func(ctx SpecContext) {
		n, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Labels).NotTo(HaveKey(drainStopLabel), "the quarantine must add the label, not the test")

		f.Report(ctx, framework.NewIncident(node))

		Eventually(ctx, func(g Gomega) {
			n, err := f.GetNode(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(n.Spec.Unschedulable).To(BeTrue())
			g.Expect(n.Labels).To(HaveKeyWithValue(drainStopLabel, "true"))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		// The pipeline stops at the drain: the drain stage and the remediation stage write nothing. The
		// RemediationRequest replaces the RebootNode CR of NVSentinel.
		Consistently(ctx, func(g Gomega) {
			for _, name := range pods {
				pod, err := f.GetPod(ctx, namespace, name)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pod.DeletionTimestamp).To(BeNil())
			}

			requests, err := f.RemediationRequestsOfIncident(ctx, node)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(requests).To(BeEmpty(), "a node with a stopped drain must not get a RemediationRequest")
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())

		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(v1alpha1.QuarantineHolds(incident.Status.Conditions)).To(BeTrue())
		Expect(f.Condition(ctx, node, v1alpha1.ConditionDrained)).To(BeNil(), "a stopped drain writes no condition")
		Expect(incident.Status.Drain).To(BeNil(), "a stopped drain writes no section")
		Expect(f.Condition(ctx, node, v1alpha1.ConditionRemediated)).To(BeNil())

		expectPodsRunning(ctx, namespace, pods...)
	})
})
