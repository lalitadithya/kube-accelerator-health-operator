package lifecyclepolicy

import (
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// Rule is a rule of the LifecyclePolicies, with the name of its policy.
type Rule struct {
	// Name is the name of the policy and of the rule, such as gpu-nodes/new-nodes.
	Name string

	// LifecycleRule is the rule in its policy.
	*incidentv1alpha1.LifecycleRule
}

// Policies holds the rules of the LifecyclePolicies that Load read.
type Policies struct {
	// evaluator holds the compiled rules in the order of evaluation.
	evaluator *ruleset.Evaluator[policyRule]
}
