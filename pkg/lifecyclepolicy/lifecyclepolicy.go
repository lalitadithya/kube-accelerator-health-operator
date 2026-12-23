package lifecyclepolicy

import (
	"context"
	"fmt"

	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// Rule is a rule of the LifecyclePolicies, with the name of its policy.
type Rule struct {
	// Name is the name of the policy and of the rule, such as gpu-nodes/new-nodes.
	Name string

	// LifecycleRule is the rule in its policy.
	*v1alpha1.LifecycleRule
}

// entry is a rule of the LifecyclePolicies as the package ruleset compiles it.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: RemediationRuleSet
type entry struct {
	// name is the name of the policy and of the rule.
	name string
	// rule is the rule in the policy.
	rule *v1alpha1.LifecycleRule
}

// Common returns the fields that every rule set has, and the functions of the criteria for a NewNode rule.
// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet.Common
func (e entry) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: e.name, Priority: int(e.rule.Priority), Match: e.rule.Match,
		CriteriaFunctions: e.rule.Trigger == v1alpha1.LifecycleTriggerNewNode}
}

// Policies holds the rules of the LifecyclePolicies that Load read.
type Policies struct {
	// evaluator holds the compiled rules in the order of evaluation.
	evaluator *ruleset.Evaluator[entry]
}

// Load reads the LifecyclePolicies with reader, and compiles the match of each rule, or fails on a rule that does not.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: Load
func Load(ctx context.Context, reader client.Reader) (*Policies, error) {
	list := &v1alpha1.LifecyclePolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the LifecyclePolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	var entries []entry

	for i := range list.Items {
		policy := &list.Items[i]

		for j := range policy.Spec.Rules {
			entries = append(entries, entry{
				name: v1alpha1.RuleSetName(policy.Name, policy.Spec.Rules[j].Name),
				rule: &policy.Spec.Rules[j],
			})
		}
	}

	evaluator, err := ruleset.Compile(entries)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the LifecyclePolicies: %w", err)
	}

	klog.FromContext(ctx).Info("Read the LifecyclePolicies", "policies", len(list.Items), "rules", len(entries))

	return &Policies{evaluator: evaluator}, nil
}

// Rules returns the rules of trigger, in the order of evaluation.
func Rules(p *Policies, trigger v1alpha1.LifecycleTrigger) []Rule {
	var rules []Rule

	for _, e := range p.evaluator.Entries() {
		if e.rule.Trigger == trigger {
			rules = append(rules, Rule{Name: e.name, LifecycleRule: e.rule})
		}
	}

	return rules
}

// Decide returns the first rule of trigger that matches input, or false when no rule of trigger matches.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Evaluator.Evaluate
func Decide(ctx context.Context, p *Policies, trigger v1alpha1.LifecycleTrigger,
	input ruleset.Input) (Rule, bool, error) {
	winner, matched, err := p.evaluator.First(ctx, input, func(e entry) bool { return e.rule.Trigger == trigger })
	if err != nil {
		err = fmt.Errorf("failed to evaluate the rules of the trigger %s: %w", trigger, err)
	}

	if !matched {
		return Rule{}, false, err
	}

	return Rule{Name: winner.name, LifecycleRule: winner.rule}, true, err
}
