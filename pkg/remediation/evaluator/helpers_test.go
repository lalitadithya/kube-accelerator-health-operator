package evaluator

import (
	"context"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The node of the Incidents of the specs.
const nodeName = "node-1"

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// policy is a RemediationPolicy named name with rules.
func policy(name string, rules ...v1alpha1.RemediationRule) *v1alpha1.RemediationPolicy {
	return &v1alpha1.RemediationPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.RemediationPolicySpec{Rules: rules},
	}
}

// withPolicies creates the policies, runs load, which reads the policies as a controller does when it starts, and
// deletes the policies again: the controllers read them only once, and the next spec reads its own.
func withPolicies[T any](ctx context.Context, load func(context.Context, client.Reader) (T, error),
	policies ...*v1alpha1.RemediationPolicy) (T, error) {
	for _, p := range policies {
		Expect(env.Client.Create(ctx, p)).To(Succeed())
	}

	loaded, err := load(ctx, env.Client)

	for _, p := range policies {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, p))).To(Succeed())
	}

	return loaded, err
}

// loadPolicies reads policies as the remediation controller does.
func loadPolicies(ctx context.Context, policies ...*v1alpha1.RemediationPolicy) *Policies {
	loaded, err := withPolicies(ctx, LoadPolicies, policies...)
	Expect(err).NotTo(HaveOccurred())

	return loaded
}

// loadTests reads the tests of policies as the quarantine controller does.
func loadTests(ctx context.Context, policies ...*v1alpha1.RemediationPolicy) *Tests {
	loaded, err := withPolicies(ctx, LoadTests, policies...)
	Expect(err).NotTo(HaveOccurred())

	return loaded
}

// incidentMatch matches the failures for which expression is true.
func incidentMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: expression}}}
}

// nodeMatch matches the failures of the Nodes for which expression is true.
func nodeMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: expression}}}
}

// rule is a rule named name that remediates the failures that match matches.
func rule(name string, priority int32, match v1alpha1.Match) v1alpha1.RemediationRule {
	return v1alpha1.RemediationRule{Name: name, Priority: priority, Match: match}
}

// stop is a rule named name that stops the remediation of the failures that match matches.
func stop(name string, priority int32, match v1alpha1.Match) v1alpha1.RemediationRule {
	return v1alpha1.RemediationRule{Name: name, Priority: priority, Match: match, Remediate: ptr.To(false)}
}

// withTests adds tests to r.
func withTests(r v1alpha1.RemediationRule, tests ...string) v1alpha1.RemediationRule {
	for _, test := range tests {
		r.Tests = append(r.Tests, v1alpha1.ValidationTestReference{Name: test})
	}

	return r
}

// onNode selects the node of the specs.
func onNode() v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: nodeName}
}

// gpu selects the GPU id.
func gpu(id string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: "GPU", Match: id}
}

// step is a recovery step.
func step(scope v1alpha1.ScopeType, action string) v1alpha1.RecoveryStep {
	return v1alpha1.RecoveryStep{Scope: scope, Action: action}
}

// impact is an impact on selector with the recovery ladder steps.
func impact(selector v1alpha1.EntitySelector, steps ...v1alpha1.RecoveryStep) v1alpha1.Impact {
	return v1alpha1.Impact{Selector: selector, RecoveryLadder: steps}
}

// failure is an open failure of the type t with impacts.
func failure(t v1alpha1.IncidentType, impacts ...v1alpha1.Impact) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{Type: t, Status: metav1.ConditionTrue, Impact: impacts}
}

// incidentOf is the Incident of the node of the specs with entries.
func incidentOf(entries ...v1alpha1.IncidentEntry) *v1alpha1.Incident {
	return &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName},
		Spec:       v1alpha1.IncidentSpec{Incidents: entries},
	}
}

// liveNode is the Node of the specs with labels, as the pass reads it.
func liveNode(labels map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: labels}}
}
