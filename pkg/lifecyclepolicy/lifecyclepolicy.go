package lifecyclepolicy

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// Rule is a rule of the LifecyclePolicies, with the name of its policy.
type Rule struct {
	// Name is the name of the policy and of the rule, such as gpu-nodes/new-nodes.
	Name string

	// LifecycleRule is the rule in its policy.
	*incidentv1alpha1.LifecycleRule
}

// policyRule is a rule of the LifecyclePolicies as the package ruleset compiles it.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: RemediationRuleSet
type policyRule struct {
	// name is the name of the policy and of the rule.
	name string
	// rule is the rule in the policy.
	rule *incidentv1alpha1.LifecycleRule
}

// Common returns the fields that every rule set has, and the functions of the criteria for a NewNode rule.
// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet.Common
func (r policyRule) Common() ruleset.RuleSet {
	return ruleset.RuleSet{
		Name:              r.name,
		Priority:          int(r.rule.Priority),
		Match:             r.rule.Match,
		CriteriaFunctions: r.rule.Trigger == incidentv1alpha1.LifecycleTriggerNewNode,
	}
}

// Policies holds the rules of the LifecyclePolicies that Load read.
type Policies struct {
	// evaluator holds the compiled rules in the order of evaluation.
	evaluator *ruleset.Evaluator[policyRule]
}

// Load reads the LifecyclePolicies with reader, and compiles the match of each rule, or fails on a rule that does not.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: Load
func Load(ctx context.Context, reader client.Reader) (*Policies, error) {
	list := &incidentv1alpha1.LifecyclePolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the LifecyclePolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	var policyRules []policyRule

	for i := range list.Items {
		policy := &list.Items[i]

		for j := range policy.Spec.Rules {
			policyRules = append(policyRules, policyRule{
				name: incidentv1alpha1.RuleName(policy.Name, policy.Spec.Rules[j].Name),
				rule: &policy.Spec.Rules[j],
			})
		}
	}

	evaluator, err := ruleset.Compile(policyRules)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the LifecyclePolicies: %w", err)
	}

	klog.FromContext(ctx).Info("Read the LifecyclePolicies", "policies", len(list.Items), "rules", len(policyRules))

	return &Policies{evaluator: evaluator}, nil
}

// Rules returns the rules of trigger, in the order of evaluation.
func Rules(policies *Policies, trigger incidentv1alpha1.LifecycleTrigger) []Rule {
	var rules []Rule

	for _, item := range policies.evaluator.Items() {
		if item.rule.Trigger == trigger {
			rules = append(rules, Rule{Name: item.name, LifecycleRule: item.rule})
		}
	}

	return rules
}

// CheckTests returns an error for each rule, other than a Preflight rule, that names a test with a Pod template.
func CheckTests(policies *Policies, tests map[string]*incidentv1alpha1.ValidationTest) error {
	var errs []error

	for _, item := range policies.evaluator.Items() {
		if item.rule.Trigger == incidentv1alpha1.LifecycleTriggerPreflight {
			continue
		}

		for _, test := range item.rule.Tests {
			validationTest, found := tests[test.Name]

			podTest := found && validationtests.PreflightOnly(validationTest)
			if podTest {
				errs = append(errs, fmt.Errorf(
					"the %s rule %s names the ValidationTest %s, whose Pod template runs only in a Preflight rule",
					item.rule.Trigger,
					item.name,
					test.Name,
				))
			}
		}
	}

	return errors.Join(errs...)
}

// InitTrigger adds the series of the metrics of the rule sets of trigger at 0, for each rule of trigger.
func InitTrigger(policies *Policies, trigger incidentv1alpha1.LifecycleTrigger) {
	policies.evaluator.InitStage(stageOf(trigger), func(item policyRule) bool { return item.rule.Trigger == trigger })
}

// stageOf returns the name of the stage of trigger in the metrics of the rule sets, such as newnode for NewNode.
func stageOf(trigger incidentv1alpha1.LifecycleTrigger) string {
	return strings.ToLower(string(trigger))
}

// Decide returns the first rule of trigger that matches input, or false when no rule of trigger matches.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Evaluator.Evaluate
func Decide(
	ctx context.Context,
	policies *Policies,
	trigger incidentv1alpha1.LifecycleTrigger,
	input ruleset.Input,
) (Rule, bool, error) {
	hasTrigger := func(item policyRule) bool { return item.rule.Trigger == trigger }

	winner, matched, err := policies.evaluator.First(ctx, stageOf(trigger), input, hasTrigger)
	if err != nil {
		err = fmt.Errorf("failed to evaluate the rules of the trigger %s: %w", trigger, err)
	}

	if !matched {
		return Rule{}, false, err
	}

	return Rule{Name: winner.name, LifecycleRule: winner.rule}, true, err
}
