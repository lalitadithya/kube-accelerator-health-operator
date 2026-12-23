package pipelinepolicy

import (
	"context"
	"errors"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// Stage gives the section of one stage in a rule, or nil when the rule has no section of the stage.
type Stage[S any] func(rule *v1alpha1.PipelineRule) *S

// The stages of the pipeline: the type parameter of each Stage is the type of its section.
var (
	// Quarantine gives the quarantine section of a rule.
	Quarantine Stage[v1alpha1.QuarantineSection] = func(rule *v1alpha1.PipelineRule) *v1alpha1.QuarantineSection {
		return rule.Quarantine
	}
	// Drain gives the drain section of a rule.
	Drain Stage[v1alpha1.DrainSection] = func(rule *v1alpha1.PipelineRule) *v1alpha1.DrainSection {
		return rule.Drain
	}
	// LogCollection gives the log collection section of a rule.
	LogCollection Stage[v1alpha1.LogCollectionSection] = func(
		rule *v1alpha1.PipelineRule) *v1alpha1.LogCollectionSection {
		return rule.LogCollection
	}
	// Remediation gives the remediation section of a rule.
	Remediation Stage[v1alpha1.RemediationSection] = func(rule *v1alpha1.PipelineRule) *v1alpha1.RemediationSection {
		return rule.Remediation
	}
	// Revalidation gives the revalidation section of a rule.
	Revalidation Stage[v1alpha1.RevalidationSection] = func(
		rule *v1alpha1.PipelineRule) *v1alpha1.RevalidationSection {
		return rule.Revalidation
	}
)

// Rule is a rule of the PipelinePolicies, with the section of one stage.
type Rule[S any] struct {
	// Name is the name of the policy and of the rule, such as gpu-nodes/default.
	Name string
	// Priority is the priority of the rule.
	Priority int32
	// Match is the match of the rule.
	Match v1alpha1.Match
	// Section is the section of the stage in the rule.
	Section *S
}

// Decision is the rule that decides a stage. Its Section is nil when no rule decides.
type Decision[S any] struct {
	Rule[S]
}

// entry is a rule of the PipelinePolicies as the package ruleset compiles it.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: RemediationRuleSet
type entry struct {
	// name is the name of the policy and of the rule.
	name string
	// policy is the name of the policy.
	policy string
	// rule is the rule in the policy.
	rule *v1alpha1.PipelineRule
}

// Common returns the fields that every rule set has.
// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet.Common
func (e entry) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: e.name, Priority: int(e.rule.Priority), Match: e.rule.Match}
}

// Policies holds the rules and the circuit breakers of the PipelinePolicies that Load read.
type Policies struct {
	// items holds the PipelinePolicies in the order of their names.
	items []v1alpha1.PipelinePolicy
	// evaluator holds the compiled rules in the order of evaluation.
	evaluator *ruleset.Evaluator[entry]
}

// Load reads the PipelinePolicies with reader, and compiles the match of each rule, or fails on a rule that does not.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: Load
func Load(ctx context.Context, reader client.Reader) (*Policies, error) {
	list := &v1alpha1.PipelinePolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the PipelinePolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	var entries []entry

	for i := range list.Items {
		policy := &list.Items[i]

		for j := range policy.Spec.Rules {
			entries = append(entries, entry{
				name:   v1alpha1.RuleSetName(policy.Name, policy.Spec.Rules[j].Name),
				policy: policy.Name,
				rule:   &policy.Spec.Rules[j],
			})
		}
	}

	evaluator, err := ruleset.Compile(entries)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the PipelinePolicies: %w", err)
	}

	if len(entries) == 0 {
		klog.FromContext(ctx).Info("No rule in the PipelinePolicies: the stages act on no node")
	} else {
		klog.FromContext(ctx).Info("Read the PipelinePolicies", "policies", len(list.Items), "rules", len(entries))
	}

	return &Policies{items: list.Items, evaluator: evaluator}, nil
}

// CheckTests returns an error that names each rule and test when a revalidation section names a test of no file.
func CheckTests(p *Policies, tests map[string]*v1alpha1.ValidationTest) error {
	var errs []error

	for _, rule := range Rules(p, Revalidation) {
		for _, test := range rule.Section.Tests {
			if _, ok := tests[test.Name]; !ok {
				errs = append(errs, fmt.Errorf("the revalidation of rule %s names the ValidationTest %s, which no "+
					"test file has", rule.Name, test.Name))
			}
		}
	}

	return errors.Join(errs...)
}

// Items returns the PipelinePolicies in the order of their names.
func (p *Policies) Items() []v1alpha1.PipelinePolicy {
	return p.items
}

// Decide returns the first rule with the section of stage that matches failure on node, or no section.
func Decide[S any](ctx context.Context, p *Policies, stage Stage[S], failure *v1alpha1.IncidentEntry,
	node *corev1.Node) (Decision[S], error) {
	winner, matched, err := p.evaluator.First(ctx, ruleset.Input{Entry: failure, Node: node},
		func(e entry) bool { return stage(e.rule) != nil })
	if err != nil {
		err = fmt.Errorf("failed to evaluate the rules: %w", err)
	}

	if !matched {
		return Decision[S]{}, err
	}

	return Decision[S]{Rule: ruleOf(winner, stage)}, err
}

// Rules returns the rules that have the section of stage, in the order of evaluation.
func Rules[S any](p *Policies, stage Stage[S]) []Rule[S] {
	var rules []Rule[S]

	for _, e := range p.evaluator.Entries() {
		if stage(e.rule) != nil {
			rules = append(rules, ruleOf(e, stage))
		}
	}

	return rules
}

// ruleOf returns the rule of e with the section of stage.
func ruleOf[S any](e entry, stage Stage[S]) Rule[S] {
	return Rule[S]{Name: e.name, Priority: e.rule.Priority, Match: e.rule.Match, Section: stage(e.rule)}
}

// MatchingPolicies returns the names of the policies with a rule of any stage that can select failure on any Node.
func MatchingPolicies(ctx context.Context, p *Policies, failure *v1alpha1.IncidentEntry) ([]string, error) {
	matched, _, err := p.evaluator.Matching(ctx, ruleset.Input{Entry: failure, AnyNode: true}, nil)
	if err != nil {
		return policyNames(matched), fmt.Errorf("failed to match the rules: %w", err)
	}

	return policyNames(matched), nil
}

// AggregatePolicies returns the names of the policies with a rule that can need more than one incident of incidentType.
func AggregatePolicies(ctx context.Context, p *Policies, incidentType v1alpha1.IncidentType) ([]string, error) {
	input := ruleset.Input{Entry: &v1alpha1.IncidentEntry{Type: incidentType}, AnyNode: true, TypeOnly: true}
	aggregate := func(_ entry, reading celrule.Reading) bool { return reading == celrule.ReadsAggregate }

	matched, _, err := p.evaluator.Matching(ctx, input, aggregate)
	if err != nil {
		return policyNames(matched), fmt.Errorf("failed to match the rules: %w", err)
	}

	return policyNames(matched), nil
}

// policyNames returns the names of the policies of the rules, once each, in the order of the names.
func policyNames(entries []entry) []string {
	var policies []string

	for _, e := range entries {
		if !slices.Contains(policies, e.policy) {
			policies = append(policies, e.policy)
		}
	}

	slices.Sort(policies)

	return policies
}
