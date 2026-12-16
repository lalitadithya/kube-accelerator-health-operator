package evaluator

import (
	"context"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The node of the failures of the specs.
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

// loadTests creates the policies, and reads their tests as the revalidation controller does when it starts. It then
// deletes the policies, so the next spec reads its own.
func loadTests(ctx context.Context, policies ...*v1alpha1.RemediationPolicy) *Tests {
	for _, p := range policies {
		Expect(env.Client.Create(ctx, p)).To(Succeed())
	}

	loaded, err := LoadTests(ctx, env.Client)

	for _, p := range policies {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, p))).To(Succeed())
	}

	Expect(err).NotTo(HaveOccurred())

	return loaded
}

// incidentMatch matches the failures for which expression is true.
func incidentMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: expression}}}
}

// rule is a rule named name that matches the failures that match matches.
func rule(name string, match v1alpha1.Match) v1alpha1.RemediationRule {
	return v1alpha1.RemediationRule{Name: name, Match: match}
}

// withTests adds tests to r.
func withTests(r v1alpha1.RemediationRule, tests ...string) v1alpha1.RemediationRule {
	for _, test := range tests {
		r.Tests = append(r.Tests, v1alpha1.ValidationTestReference{Name: test})
	}

	return r
}

// gpuFailure is an open failure of the GPU id, whose recovery ladder starts with a reset of the GPU.
func gpuFailure(id string) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed, Status: metav1.ConditionTrue,
		Impact: []v1alpha1.Impact{{
			Selector:       v1alpha1.EntitySelector{Kind: "GPU", Match: id},
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}},
		}},
	}
}

// liveNode is the Node of the specs, as the pass reads it.
func liveNode() *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
}
