package pipelinepolicy

import (
	"context"
	"fmt"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// nameCounter counts the names that uniqueName gives.
var nameCounter atomic.Int64

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, nameCounter.Add(1))
}

// createPolicy creates a PipelinePolicy with name and rules, and deletes it after the spec. It returns the name.
func createPolicy(ctx context.Context, name string, rules ...incidentv1alpha1.PipelineRule) string {
	GinkgoHelper()

	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       incidentv1alpha1.PipelinePolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})

	return name
}

// load loads the PipelinePolicies of the API server, as a stage does when it starts.
func load(ctx context.Context) *Policies {
	GinkgoHelper()

	policies, err := Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	return policies
}

// rule returns a rule with name, priority and no section, which matches the entries for which expression is true.
func rule(name string, priority int32, expression string) incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:     name,
		Priority: priority,
		Match: incidentv1alpha1.Match{
			All: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindIncident, Expression: expression}},
		},
	}
}

// withQuarantine gives the rule a quarantine section that cordons the node, or that turns the quarantine off.
func withQuarantine(pipelineRule incidentv1alpha1.PipelineRule, enabled bool) incidentv1alpha1.PipelineRule {
	pipelineRule.Quarantine = &incidentv1alpha1.QuarantineSection{Enabled: enabled}
	if enabled {
		pipelineRule.Quarantine.Cordon = &incidentv1alpha1.Cordon{}
	}

	return pipelineRule
}

// withDrain gives the rule a drain section that evicts every pod, or that turns the drain off.
func withDrain(pipelineRule incidentv1alpha1.PipelineRule, enabled bool) incidentv1alpha1.PipelineRule {
	pipelineRule.Drain = &incidentv1alpha1.DrainSection{Enabled: enabled}
	if enabled {
		pipelineRule.Drain.Policies = []incidentv1alpha1.PodPolicy{{Mode: incidentv1alpha1.DrainModeEvict}}
	}

	return pipelineRule
}

// withRemediation gives the rule a remediation section.
func withRemediation(pipelineRule incidentv1alpha1.PipelineRule, enabled bool) incidentv1alpha1.PipelineRule {
	pipelineRule.Remediation = &incidentv1alpha1.RemediationSection{Enabled: enabled}

	return pipelineRule
}

// entryOf returns an open entry of entryType with one impact: a device entry names a GPU, else it selects node-a.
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

// names returns the names of rules.
func names[S any](rules []Rule[S]) []string {
	ruleNames := make([]string, 0, len(rules))
	for _, r := range rules {
		ruleNames = append(ruleNames, r.Name)
	}

	return ruleNames
}
