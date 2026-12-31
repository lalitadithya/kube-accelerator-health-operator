package pipelinepolicy

import (
	"context"
	"fmt"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// nameCounter counts the names that uniqueName gives.
var nameCounter atomic.Int64

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, nameCounter.Add(1))
}

// createPolicy creates a PipelinePolicy with name and rules, and deletes it after the spec.
func createPolicy(ctx context.Context, name string, rules ...incidentv1alpha1.PipelineRule) {
	GinkgoHelper()

	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       incidentv1alpha1.PipelinePolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})
}

// load loads the PipelinePolicies of the API server, as a stage does when it starts.
func load(ctx context.Context) *Policies {
	GinkgoHelper()

	policies, err := Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	return policies
}

// rule returns a rule with name, priority and no policy, which matches the entries for which expression is true.
func rule(name string, priority int32, expression string) incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:     name,
		Priority: priority,
		Match: incidentv1alpha1.Match{
			All: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindIncident, Expression: expression}},
		},
	}
}

// withQuarantine gives the rule a quarantine policy that cordons the node, or that turns the quarantine off.
func withQuarantine(pipelineRule incidentv1alpha1.PipelineRule, enabled bool) incidentv1alpha1.PipelineRule {
	pipelineRule.Quarantine = &incidentv1alpha1.QuarantinePolicy{Enabled: enabled}
	if enabled {
		pipelineRule.Quarantine.Cordon = &incidentv1alpha1.Cordon{Enabled: true}
	}

	return pipelineRule
}

// withDrain gives the rule a drain policy that evicts every pod, or that turns the drain off.
func withDrain(pipelineRule incidentv1alpha1.PipelineRule, enabled bool) incidentv1alpha1.PipelineRule {
	pipelineRule.Drain = &incidentv1alpha1.DrainPolicy{Enabled: enabled}
	if enabled {
		pipelineRule.Drain.PodPolicies = []incidentv1alpha1.PodPolicy{{Mode: incidentv1alpha1.DrainModeEvict}}
	}

	return pipelineRule
}

// entryOf returns an unresolved entry of entryType with one impact: a device entry names a GPU, else it selects node-a.
func entryOf(entryType incidentv1alpha1.IncidentType) *incidentv1alpha1.IncidentEntry {
	impact := incidentv1alpha1.Impact{Reason: "GpuXidError", Agent: "monitors/gpu-health-monitor"}

	isDeviceEntry := entryType == incidentv1alpha1.IncidentTypeDeviceFailed ||
		entryType == incidentv1alpha1.IncidentTypeDeviceDegraded
	if isDeviceEntry {
		impact.Entity = "gpu/GPU-0"

		return &incidentv1alpha1.IncidentEntry{Type: entryType, Impact: []incidentv1alpha1.Impact{impact}}
	}

	return &incidentv1alpha1.IncidentEntry{
		Type:     entryType,
		Selector: &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: "node-a"},
		Impact:   []incidentv1alpha1.Impact{impact},
	}
}

// gpuNode returns a Node with labels, as a stage gives it to the rules.
func gpuNode(labels map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: labels}}
}

// createUntypedPolicy creates a PipelinePolicy with rules of any shape, as YAML has, and returns the error.
func createUntypedPolicy(ctx context.Context, policyRules ...map[string]any) error {
	ruleList := make([]any, 0, len(policyRules))
	for _, rule := range policyRules {
		ruleList = append(ruleList, rule)
	}

	policy := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"rules": ruleList}}}
	policy.SetGroupVersionKind(incidentv1alpha1.GroupVersion.WithKind("PipelinePolicy"))
	policy.SetName(uniqueName("pipelinepolicy"))

	err := env.Client.Create(ctx, policy)
	if err == nil {
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
		})
	}

	return err
}

// untypedRule returns a rule with name, match, and the key and value pairs of outcome, else an enabled remediation.
func untypedRule(name string, match map[string]any, outcome ...any) map[string]any {
	rule := map[string]any{"name": name}
	if match != nil {
		rule["match"] = match
	}

	if len(outcome) == 0 {
		outcome = stagePolicy("remediation", true)
	}

	for i := 0; i+1 < len(outcome); i += 2 {
		rule[outcome[i].(string)] = outcome[i+1]
	}

	return rule
}

// stagePolicy returns the key and the value of the policy of stage, with enabled and the key and value pairs of fields.
func stagePolicy(stage string, enabled bool, fields ...any) []any {
	value := map[string]any{"enabled": enabled}
	for i := 0; i+1 < len(fields); i += 2 {
		value[fields[i].(string)] = fields[i+1]
	}

	return []any{stage, value}
}

// allOf returns a match with the all list matchRules.
func allOf(matchRules ...map[string]any) map[string]any {
	return map[string]any{"all": anyList(matchRules)}
}

// anyList returns matchRules as a list of any.
func anyList(matchRules []map[string]any) []any {
	list := make([]any, 0, len(matchRules))
	for _, rule := range matchRules {
		list = append(list, rule)
	}

	return list
}

// nodeRule returns a Node rule with expression.
func nodeRule(expression string) map[string]any {
	return map[string]any{"kind": string(incidentv1alpha1.RuleKindNode), "expression": expression}
}

// podRule returns a Pod rule with expression.
func podRule(expression string) map[string]any {
	return map[string]any{"kind": string(incidentv1alpha1.RuleKindPod), "expression": expression}
}

// expectInvalid checks that the API server rejected a policy as invalid, with each of messages.
func expectInvalid(err error, messages ...string) {
	Expect(err).To(HaveOccurred())
	Expect(apierrors.IsInvalid(err)).To(BeTrue(), "want an invalid policy, got %v", err)

	for _, message := range messages {
		Expect(err).To(MatchError(ContainSubstring(message)))
	}
}
