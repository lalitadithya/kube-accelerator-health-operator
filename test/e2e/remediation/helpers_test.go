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

// The rules of the policy of the suite, as policy/rule. The status of an Incident names the rule that decided each
// stage.
var (
	quarantineRuleSet  = v1alpha1.RuleSetName(policyName, "basic-match-rule")
	drainRuleSet       = v1alpha1.RuleSetName(policyName, "all-nodes")
	remediationRuleSet = v1alpha1.RuleSetName(policyName, "default")
)

// workloadPrefix starts the name of each namespace of the workloads of the specs. The drain rule of the suite evicts
// only the pods of these namespaces.
const workloadPrefix = "e2e-remediation-"

// basicMatchTaint is the taint of the quarantine, as the taint of `basic-matching-configmap.yaml` of NVSentinel.
var basicMatchTaint = corev1.Taint{Key: "AggregatedNodeHealth", Value: "False", Effect: corev1.TaintEffectNoSchedule}

// pipelineControllers are the controllers that read the policies of the suite. The revalidation controller reads the
// PipelinePolicy too, and records the end of the validation that the release of the quarantine waits for.
var pipelineControllers = []string{framework.Quarantine, framework.Drainer, framework.Remediation,
	framework.Revalidation}

// pipelinePolicies returns the policy of the suite. Each of its rules has the section of one stage, so each stage
// keeps the rule name of the earlier policies. The quarantine rule cordons and taints a node for each failure of a
// node or of a device, as `basic-matching-configmap.yaml` of NVSentinel. The drain rule evicts the pods of the
// workloads of the specs, as `nd-all-modes.yaml`. The remediation rule remediates the same failures, as the
// configuration of fault-remediation that Tilt deploys.
//
// The revalidation rule names no test, so the quarantine stage releases the node after the remediation and the end of
// the failures.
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
				Name:        "default",
				Match:       v1alpha1.Match{All: []v1alpha1.Rule{failed}},
				Remediation: &v1alpha1.RemediationSection{Enabled: true},
			},
			{
				Name:         "release",
				Match:        v1alpha1.Match{All: []v1alpha1.Rule{failed}},
				Revalidation: &v1alpha1.RevalidationSection{Enabled: true},
			},
		}},
	}}
}

// stopLabel is the node label that the stop rule of [stopPolicy] matches, as the label
// e2e.nvsentinel.nvidia.com/remediation-stop of `fr-stop-rule-set.toml` of NVSentinel.
const stopLabel = framework.TestLabelPrefix + "remediation-stop"

// stopPolicy returns the PipelinePolicy of `fr-stop-rule-set.toml` of NVSentinel. Its rule turns the remediation off
// for each node with [stopLabel]. Its priority is higher than the priority of the default rule of the suite.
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

// waitForQuarantine waits until the quarantine of the suite holds the node: the node is cordoned and has the taint,
// and the condition Quarantined names the rule. It ports the wait for the cordon of TriggerFullRemediationFlow of
// NVSentinel.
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
	Expect(condition.Message).To(ContainSubstring(quarantineRuleSet))
}

// waitForRelease waits until the TTL controller deletes the Incident of the node after the release. It
// returns the last version of the Incident from states. The quarantine released the node: the condition
// Quarantined is False with the reason Unquarantined. The release removes the cordon and the taint before it records
// the condition.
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

// expectRemediation checks the remediation section of the Incident of the node: the rule set, the action, the target
// and the request. The section replaces the remediation decision that fault-remediation records on the health event.
// The decision also records a generation of the Incident. The start time and the generation change from run to run,
// so the comparison leaves them out.
func expectRemediation(ctx context.Context, node string, want v1alpha1.RemediationStatus) {
	GinkgoHelper()

	incident, err := f.GetIncident(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(incident.Status.Remediation).NotTo(BeNil(), "the Incident %s has no remediation section", node)

	got := incident.Status.Remediation.DeepCopy()
	Expect(got.ObservedGeneration).To(BeNumerically(">", 0), "the decision records no generation")
	Expect(got.ObservedGeneration).To(BeNumerically("<=", incident.Generation),
		"the decision records a generation that the Incident does not have")

	got.StartTime, got.ObservedGeneration = nil, 0
	Expect(*got).To(Equal(want))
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

// waitForNewRemediationRequest waits until the Incident of the node controls a RemediationRequest with a UID that is
// not in old, and returns the request. A new request can reuse the name of a deleted one.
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

// consistentlyRemediationRequests checks for [framework.NeverTimeout] that the Incident of the node controls only the
// RemediationRequests with the UIDs uids. It ports WaitForNoCR of NVSentinel.
func consistentlyRemediationRequests(ctx context.Context, node string, uids ...types.UID) {
	GinkgoHelper()

	Consistently(ctx, func(g Gomega) {
		got, err := requestUIDs(ctx, node)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got).To(ConsistOf(uids))
	}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
}
