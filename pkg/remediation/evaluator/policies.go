// Package evaluator decides the remediation of a node with the rule sets of the RemediationPolicies. It holds the
// ruleSets of the configuration of the fault-remediation of NVSentinel, which stop the remediation of the faults that
// they match, as rules of the RemediationPolicies.
package evaluator

import (
	"context"
	"fmt"
	"maps"

	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// remediationRuleSet is one rule of a RemediationPolicy.
type remediationRuleSet struct {
	name string
	rule v1alpha1.RemediationRule
}

// Common returns the fields that every rule set has.
func (r remediationRuleSet) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: r.name, Priority: int(r.rule.Priority), Match: r.rule.Match}
}

// stopped reports whether the rule set stops the remediation, as a rule set with remediation.stop does in
// fault-remediation. A rule that a policy stored with no remediate remediates, as the default of the API says.
func (r remediationRuleSet) stopped() bool {
	return r.rule.Remediate != nil && !*r.rule.Remediate
}

// Policies is the rule sets of the RemediationPolicies. The remediation controller reads them once, when it starts, as
// the fault-remediation of NVSentinel reads its configuration: a change of a policy takes effect when the controller
// starts again.
type Policies struct {
	ruleSets  map[string]remediationRuleSet
	evaluator *ruleset.Evaluator[remediationRuleSet]
	// order is the place of each rule set in the order of evaluation: the highest priority first.
	order map[string]int
}

// LoadPolicies reads the RemediationPolicies with reader, which reads from the API server, and compiles their rules,
// in the order of the names of the policies and of their rules. It fails when a rule does not compile, so the
// controller does not start with a policy that it cannot apply. The quarantine controller reads the tests of the rules
// (see LoadTests).
func LoadPolicies(ctx context.Context, reader client.Reader) (*Policies, error) {
	ruleSets, evaluator, err := loadRuleSets(ctx, reader, func(v1alpha1.RemediationRule) bool { return true })
	if err != nil {
		return nil, fmt.Errorf("failed to initialize the RemediationPolicies: %w", err)
	}

	policies := &Policies{ruleSets: map[string]remediationRuleSet{}, evaluator: evaluator, order: map[string]int{}}

	for _, ruleSet := range ruleSets {
		policies.ruleSets[ruleSet.name] = ruleSet
	}

	for i, name := range evaluator.Names() {
		policies.order[name] = i
	}

	if len(ruleSets) == 0 {
		klog.FromContext(ctx).Info("No RemediationPolicy: the remediation controller remediates no node")
	} else {
		klog.FromContext(ctx).Info("Read the RemediationPolicies", "ruleSets", evaluator.Names())
	}

	return policies, nil
}

// loadRuleSets reads the RemediationPolicies with reader, and compiles the rules for which keep is true, in the order
// of the names of the policies and of their rules.
func loadRuleSets(ctx context.Context, reader client.Reader, keep func(v1alpha1.RemediationRule) bool) (
	[]remediationRuleSet, *ruleset.Evaluator[remediationRuleSet], error) {
	list := &v1alpha1.RemediationPolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, nil, fmt.Errorf("failed to list the RemediationPolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	var ruleSets []remediationRuleSet

	for _, policy := range list.Items {
		for _, rule := range policy.Spec.Rules {
			if keep(rule) {
				ruleSets = append(ruleSets, remediationRuleSet{name: v1alpha1.RuleSetName(policy.Name, rule.Name),
					rule: rule})
			}
		}
	}

	evaluator, err := ruleset.Compile(ruleSets)
	if err != nil {
		return nil, nil, err
	}

	return ruleSets, evaluator, nil
}

// Parameters returns the parameters of the recorded rule set ruleSet, for its RemediationRequest. ok is false when
// the RemediationPolicies no longer have the rule set, for example after a change of a policy and a restart.
func (p *Policies) Parameters(ruleSet string) (parameters map[string]string, ok bool) {
	recorded, ok := p.ruleSets[ruleSet]
	if !ok {
		return nil, false
	}

	return maps.Clone(recorded.rule.Parameters), true
}
