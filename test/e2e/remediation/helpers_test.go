//go:build e2e

package remediation

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// policyName is the name of each policy of the suite.
const policyName = "e2e-remediation"

// workloadPrefix starts the namespaces of the workloads, whose pods are the only pods that the drain rule evicts.
const workloadPrefix = "e2e-remediation-"

// basicMatchTaint is the taint of the quarantine, as the taint of `basic-matching-configmap.yaml` of NVSentinel.
var basicMatchTaint = corev1.Taint{Key: "AggregatedNodeHealth", Value: "False", Effect: corev1.TaintEffectNoSchedule}

// pipelinePolicies returns the policy of the suite, with one rule for each stage.
func pipelinePolicies() []client.Object {
	failed := v1alpha1.Rule{Kind: v1alpha1.RuleKindIncident, Expression: "incident.type in ['NodeFailed', 'DeviceFailed']"}

	return []client.Object{&v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName},
		Spec: v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{
			{
				Name:  "basic-match-rule",
				Match: v1alpha1.Match{All: []v1alpha1.Rule{failed}},
				Quarantine: &v1alpha1.QuarantineSection{
					Enabled: true,
					Cordon:  &v1alpha1.Cordon{},
					Taint:   &basicMatchTaint,
				},
			},
			{
				Name:  "all-nodes",
				Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: "true"}}},
				Drain: &v1alpha1.DrainSection{Enabled: true, Policies: []v1alpha1.PodPolicy{{
					Namespaces: []string{workloadPrefix + "*"},
					Mode:       v1alpha1.DrainModeEvict,
				}}},
			},
			{
				Name:         "default",
				Match:        v1alpha1.Match{All: []v1alpha1.Rule{failed}},
				Remediation:  &v1alpha1.RemediationSection{Enabled: true},
				Revalidation: &v1alpha1.RevalidationSection{Enabled: true},
			},
		}},
	}}
}

// waitForQuarantine waits until the node has the cordon and the taint, and the condition Quarantined is Succeeded.
func waitForQuarantine(ctx context.Context, node string) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		n, err := f.GetNode(ctx, node)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(n.Spec.Unschedulable).To(BeTrue(), "the node %s is not cordoned", node)
		g.Expect(n.Spec.Taints).To(ContainElement(And(HaveField("Key", basicMatchTaint.Key),
			HaveField("Value", basicMatchTaint.Value), HaveField("Effect", basicMatchTaint.Effect))))
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

	condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded)
	Expect(condition.Message).To(Equal("Quarantined"))
}

// waitForRelease waits for the release of the node, checks it, and returns the last version of its Incident.
func waitForRelease(ctx context.Context, node string, states *framework.StateRecorder) *v1alpha1.Incident {
	GinkgoHelper()

	released := states.WaitForDeletion(ctx)
	Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
		Equal(v1alpha1.ReasonUnquarantined))

	n, err := f.GetNode(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(n.Spec.Unschedulable).To(BeFalse(), "the release did not uncordon the node %s", node)
	Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))

	return released
}

// expectRemediation checks that the remediation section of the node is want, apart from the generation.
func expectRemediation(ctx context.Context, node string, want v1alpha1.RemediationStatus) {
	GinkgoHelper()

	incident, err := f.GetIncident(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(incident.Status.Remediation).NotTo(BeNil(), "the Incident %s has no remediation section", node)

	got := incident.Status.Remediation.DeepCopy()
	Expect(got.ObservedGeneration).To(BeNumerically(">", 0), "the decision records no generation")
	Expect(got.ObservedGeneration).To(BeNumerically("<=", incident.Generation),
		"the decision records a generation that the Incident does not have")

	got.ObservedGeneration = 0
	Expect(*got).To(Equal(want))
}

// planOf returns the remediation section of a plan with no test for a failure of the type, with one target: entity.
func planOf(failure v1alpha1.IncidentType, entity v1alpha1.EntitySelector,
	ladder ...v1alpha1.RecoveryStep) v1alpha1.RemediationStatus {
	return v1alpha1.RemediationStatus{Plan: &v1alpha1.RemediationPlan{
		Type:    failure,
		Targets: []v1alpha1.RemediationTarget{{Entity: entity, Ladder: ladder}},
	}}
}
