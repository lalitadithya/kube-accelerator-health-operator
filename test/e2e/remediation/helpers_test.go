//go:build e2e

package remediation

import (
	"context"
	"fmt"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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

// pipelineControllers are the controllers that read the policies of the suite.
var pipelineControllers = []string{framework.Quarantine, framework.Drainer, framework.Remediation}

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

// stopLabel is the node label of the stop rule of [stopPolicy], as e2e.nvsentinel.nvidia.com/remediation-stop.
const stopLabel = framework.TestLabelPrefix + "remediation-stop"

// stopPolicy returns `fr-stop-rule-set.toml` of NVSentinel: it turns off the remediation of a node with [stopLabel].
func stopPolicy() *v1alpha1.PipelinePolicy {
	return &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName + "-stop"},
		Spec: v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{{
			Name:     "remediation-stop",
			Priority: 100,
			Match: v1alpha1.Match{All: []v1alpha1.Rule{{
				Kind: v1alpha1.RuleKindNode,
				Expression: fmt.Sprintf("%q in node.metadata.labels && node.metadata.labels[%q] == 'true'",
					stopLabel, stopLabel),
			}}},
			Remediation: &v1alpha1.RemediationSection{Enabled: false},
		}}},
	}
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

// rebootStep is the recovery step of the default action: a reboot of the node.
var rebootStep = v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode, Action: framework.DefaultAction}

// openNodeImpact matches an open impact of a node failure with the reason of the reporter: it names no device.
func openNodeImpact(reason string) OmegaMatcher {
	return And(HaveField("Entity", BeEmpty()), HaveField("Reason", framework.ReporterAgent+"/"+reason),
		HaveField("Resolved", false))
}

// requestUIDs returns the UIDs of the RemediationRequests that the Incident of the node controls.
func requestUIDs(ctx context.Context, node string) ([]types.UID, error) {
	requests, err := f.RemediationRequestsOfIncident(ctx, node)
	if err != nil {
		return nil, err
	}

	uids := make([]types.UID, 0, len(requests))
	for _, request := range requests {
		uids = append(uids, request.UID)
	}

	return uids, nil
}

// waitForNewRemediationRequest waits for a RemediationRequest of the Incident with a UID not in old, and returns it.
func waitForNewRemediationRequest(ctx context.Context, node string, old ...types.UID) *v1alpha1.RemediationRequest {
	GinkgoHelper()

	var found *v1alpha1.RemediationRequest

	Eventually(ctx, func(g Gomega) {
		requests, err := f.RemediationRequestsOfIncident(ctx, node)
		g.Expect(err).NotTo(HaveOccurred())

		i := slices.IndexFunc(requests, func(request v1alpha1.RemediationRequest) bool {
			return !slices.Contains(old, request.UID)
		})
		g.Expect(i).NotTo(Equal(-1), "the Incident %s controls no new RemediationRequest", node)

		found = &requests[i]
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

	return found
}

// consistentlyRemediationRequests checks that the Incident of the node controls only the requests with the uids.
func consistentlyRemediationRequests(ctx context.Context, node string, uids ...types.UID) {
	GinkgoHelper()

	Consistently(ctx, func(g Gomega) {
		got, err := requestUIDs(ctx, node)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got).To(ConsistOf(uids))
	}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
}
