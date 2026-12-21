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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// nameCounter counts the names that uniqueName gives.
var nameCounter atomic.Int64

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, nameCounter.Add(1))
}

// createPolicy creates a PipelinePolicy with name and rules, and deletes it after the spec. It returns the name.
func createPolicy(ctx context.Context, name string, rules ...v1alpha1.PipelineRule) string {
	GinkgoHelper()

	policy := &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.PipelinePolicySpec{Rules: rules},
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

// rule returns a rule with name, priority and no section, which matches the failures for which expression is true.
func rule(name string, priority int32, expression string) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Priority: priority, Match: v1alpha1.Match{All: []v1alpha1.Rule{
		{Kind: v1alpha1.RuleKindIncident, Expression: expression},
	}}}
}

// withQuarantine gives the rule a quarantine section that cordons the node, or that turns the quarantine off.
func withQuarantine(r v1alpha1.PipelineRule, enabled bool) v1alpha1.PipelineRule {
	r.Quarantine = &v1alpha1.QuarantineSection{Enabled: enabled}
	if enabled {
		r.Quarantine.Cordon = &v1alpha1.Cordon{}
	}

	return r
}

// withDrain gives the rule a drain section that evicts every pod, or that turns the drain off.
func withDrain(r v1alpha1.PipelineRule, enabled bool) v1alpha1.PipelineRule {
	r.Drain = &v1alpha1.DrainSection{Enabled: enabled}
	if enabled {
		r.Drain.Policies = []v1alpha1.PodPolicy{{Mode: v1alpha1.DrainModeEvict}}
	}

	return r
}

// withRemediation gives the rule a remediation section.
func withRemediation(r v1alpha1.PipelineRule, enabled bool) v1alpha1.PipelineRule {
	r.Remediation = &v1alpha1.RemediationSection{Enabled: enabled}

	return r
}

// withRevalidation gives the rule a revalidation section with tests, or with no test when tests is empty.
func withRevalidation(r v1alpha1.PipelineRule, tests ...string) v1alpha1.PipelineRule {
	r.Revalidation = &v1alpha1.RevalidationSection{Enabled: len(tests) > 0}
	for _, test := range tests {
		r.Revalidation.Tests = append(r.Revalidation.Tests, v1alpha1.ValidationTestReference{Name: test})
	}

	return r
}

// failure returns an open failure of type t with one impact: a device failure names a GPU, else it selects node-a.
func failure(t v1alpha1.IncidentType) *v1alpha1.IncidentEntry {
	impact := v1alpha1.Impact{Reason: "GpuXidError", Agent: "gpu-health-monitor"}

	if t == v1alpha1.IncidentTypeDeviceFailed || t == v1alpha1.IncidentTypeDeviceDegraded {
		impact.Entity = &v1alpha1.EntitySelector{Kind: "GPU", Match: "GPU-0"}

		return &v1alpha1.IncidentEntry{Type: t, Impact: []v1alpha1.Impact{impact}}
	}

	return &v1alpha1.IncidentEntry{Type: t, Selector: &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode,
		Match: "node-a"}, Impact: []v1alpha1.Impact{impact}}
}

// gpuNode returns a Node with labels, as a stage gives it to the rules.
func gpuNode(labels map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: labels}}
}

// names returns the names of rules.
func names[S any](rules []Rule[S]) []string {
	out := make([]string, 0, len(rules))
	for _, r := range rules {
		out = append(out, r.Name)
	}

	return out
}
