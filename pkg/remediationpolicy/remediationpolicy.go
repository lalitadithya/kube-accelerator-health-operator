// Package remediationpolicy reads the rules of the RemediationPolicies for two stages. The remediation stage decides
// the remediations with the rules, and the revalidation stage reads only their tests. Each stage reads the policies
// once, when it starts.
package remediationpolicy

import (
	"context"
	"fmt"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// RuleSet is one rule of a RemediationPolicy, with its name: the name of the policy and of the rule.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: RemediationRuleSet
type RuleSet struct {
	Name string
	Rule v1alpha1.RemediationRule
}

// Common returns the fields that every rule set has.
// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet.Common
func (r RuleSet) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: r.Name, Priority: int(r.Rule.Priority), Match: r.Rule.Match}
}

// Load reads the RemediationPolicies with reader, and compiles the rules for which keep is true. The rules come in the
// order of the policy names, then in their order in the policy. fault-remediation reads its rule sets from a TOML file.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: Load
func Load(ctx context.Context, reader client.Reader, keep func(v1alpha1.RemediationRule) bool) (
	[]RuleSet, *ruleset.Evaluator[RuleSet], error) {
	list := &v1alpha1.RemediationPolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, nil, fmt.Errorf("failed to list the RemediationPolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	var ruleSets []RuleSet

	for _, policy := range list.Items {
		for _, rule := range policy.Spec.Rules {
			if keep(rule) {
				ruleSets = append(ruleSets, RuleSet{Name: v1alpha1.RuleSetName(policy.Name, rule.Name), Rule: rule})
			}
		}
	}

	evaluator, err := ruleset.Compile(ruleSets)
	if err != nil {
		return nil, nil, err
	}

	return ruleSets, evaluator, nil
}
