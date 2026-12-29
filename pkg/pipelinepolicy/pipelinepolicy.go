package pipelinepolicy

import (
	"context"
	"errors"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// Stage is one stage of the pipeline: its name in the metrics of the rule sets, and its section in a rule.
type Stage[S any] struct {
	// Name names the stage in the metrics of the rule sets.
	Name string
	// Section gives the section of the stage in a rule, or nil when the rule has no section of the stage.
	Section func(rule *incidentv1alpha1.PipelineRule) *S
}

// IncidentService names the incident service in the metrics of the rule sets: it matches the rules of any stage.
const IncidentService = "incident-service"

// The stages of the pipeline: the type parameter of each Stage is the type of its section.
var (
	// Quarantine gives the quarantine section of a rule.
	Quarantine = Stage[incidentv1alpha1.QuarantineSection]{
		Name: "quarantine",
		Section: func(rule *incidentv1alpha1.PipelineRule) *incidentv1alpha1.QuarantineSection {
			return rule.Quarantine
		},
	}
	// Drain gives the drain section of a rule.
	Drain = Stage[incidentv1alpha1.DrainSection]{
		Name: "drainer",
		Section: func(rule *incidentv1alpha1.PipelineRule) *incidentv1alpha1.DrainSection {
			return rule.Drain
		},
	}
	// LogCollection gives the log collection section of a rule.
	LogCollection = Stage[incidentv1alpha1.LogCollectionSection]{
		Name: "logcollector",
		Section: func(rule *incidentv1alpha1.PipelineRule) *incidentv1alpha1.LogCollectionSection {
			return rule.LogCollection
		},
	}
	// Remediation gives the remediation section of a rule.
	Remediation = Stage[incidentv1alpha1.RemediationSection]{
		Name: "remediation",
		Section: func(rule *incidentv1alpha1.PipelineRule) *incidentv1alpha1.RemediationSection {
			return rule.Remediation
		},
	}
	// Revalidation gives the revalidation section of a rule.
	Revalidation = Stage[incidentv1alpha1.RevalidationSection]{
		Name: "revalidation",
		Section: func(rule *incidentv1alpha1.PipelineRule) *incidentv1alpha1.RevalidationSection {
			return rule.Revalidation
		},
	}
)

// Rule is a rule of the PipelinePolicies, with the section of one stage.
type Rule[S any] struct {
	// Name is the name of the policy and of the rule, such as gpu-nodes/default.
	Name string
	// Policy is the name of the policy of the rule, such as gpu-nodes.
	Policy string
	// Priority is the priority of the rule.
	Priority int32
	// Match is the match of the rule.
	Match incidentv1alpha1.Match
	// Section is the section of the stage in the rule.
	Section *S
}

// Decision is the rule that decides a stage. Its Section is nil when no rule decides.
type Decision[S any] struct {
	Rule[S]
}

// policyRule is a rule of the PipelinePolicies as the package ruleset compiles it.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: RemediationRuleSet
type policyRule struct {
	// name is the name of the policy and of the rule.
	name string
	// policy is the name of the policy.
	policy string
	// rule is the rule in the policy.
	rule *incidentv1alpha1.PipelineRule
}

// Common returns the fields that every rule set has.
// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet.Common
func (r policyRule) Common() ruleset.RuleSet {
	return ruleset.RuleSet{
		Name:     r.name,
		Priority: int(r.rule.Priority),
		Match:    r.rule.Match,
	}
}

// Policies holds the rules and the circuit breakers of the PipelinePolicies that Load read.
type Policies struct {
	// items holds the PipelinePolicies in the order of their names.
	items []incidentv1alpha1.PipelinePolicy
	// evaluator holds the compiled rules in the order of evaluation.
	evaluator *ruleset.Evaluator[policyRule]
}

// Load reads the PipelinePolicies with reader, and compiles the match of each rule, or fails on a rule that does not.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: Load
func Load(ctx context.Context, reader client.Reader) (*Policies, error) {
	list := &incidentv1alpha1.PipelinePolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the PipelinePolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	var policyRules []policyRule

	for i := range list.Items {
		policy := &list.Items[i]

		for j := range policy.Spec.Rules {
			policyRules = append(policyRules, policyRule{
				name:   incidentv1alpha1.RuleName(policy.Name, policy.Spec.Rules[j].Name),
				policy: policy.Name,
				rule:   &policy.Spec.Rules[j],
			})
		}
	}

	evaluator, err := ruleset.Compile(policyRules)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the PipelinePolicies: %w", err)
	}

	if len(policyRules) == 0 {
		klog.FromContext(ctx).Info("No rule in the PipelinePolicies: the stages act on no node")
	} else {
		klog.FromContext(ctx).Info("Read the PipelinePolicies", "policies", len(list.Items), "rules", len(policyRules))
	}

	return &Policies{items: list.Items, evaluator: evaluator}, nil
}

// CheckTests returns an error for each test of a revalidation section of no file, of a Pod, or that skips one node.
func CheckTests(policies *Policies, tests map[string]*incidentv1alpha1.ValidationTest) error {
	var errs []error

	for _, rule := range Rules(policies, Revalidation) {
		for _, test := range rule.Section.Tests {
			validationTest, found := tests[test.Name]
			if !found {
				errs = append(errs, fmt.Errorf(
					"the revalidation of rule %s names the ValidationTest %s, which no test file has",
					rule.Name,
					test.Name,
				))

				continue
			}

			if validationtests.PreflightOnly(validationTest) {
				errs = append(errs, fmt.Errorf(
					"the revalidation of rule %s names the ValidationTest %s, whose Pod template runs only in a "+
						"Preflight rule",
					rule.Name,
					test.Name,
				))

				continue
			}

			spec := validationTest.Spec
			needsPeers := spec.MinimumNodesPerBatch > 1

			skipsOneNode := needsPeers && spec.BatchFailurePolicy == incidentv1alpha1.BatchFailurePolicyIgnore
			if skipsOneNode {
				errs = append(errs, fmt.Errorf(
					"the revalidation of rule %s names the ValidationTest %s, which needs %d nodes in a run and skips "+
						"one node with the batchFailurePolicy Ignore",
					rule.Name,
					test.Name,
					spec.MinimumNodesPerBatch,
				))
			}
		}
	}

	return errors.Join(errs...)
}

// Items returns the PipelinePolicies in the order of their names.
func (p *Policies) Items() []incidentv1alpha1.PipelinePolicy {
	return p.items
}

// InitStage adds the series of the metrics of the rule sets of stage at 0, for each rule with the section of stage.
func InitStage[S any](policies *Policies, stage Stage[S]) {
	policies.evaluator.InitStage(stage.Name, func(item policyRule) bool { return stage.Section(item.rule) != nil })
}

// InitIncidentService adds the series of the metrics of the rule sets of the incident service at 0, for each rule.
func InitIncidentService(policies *Policies) {
	policies.evaluator.InitStage(IncidentService, func(policyRule) bool { return true })
}

// Decide returns the first rule with the section of stage that matches entry on node, or no section.
func Decide[S any](
	ctx context.Context,
	policies *Policies,
	stage Stage[S],
	entry *incidentv1alpha1.IncidentEntry,
	node *corev1.Node,
) (Decision[S], error) {
	input := ruleset.Input{Entry: entry, Node: node}
	hasSection := func(item policyRule) bool { return stage.Section(item.rule) != nil }

	winner, matched, err := policies.evaluator.First(ctx, stage.Name, input, hasSection)
	if err != nil {
		err = fmt.Errorf("failed to evaluate the rules: %w", err)
	}

	if !matched {
		return Decision[S]{}, err
	}

	return Decision[S]{Rule: ruleOf(winner, stage)}, err
}

// Rules returns the rules that have the section of stage, in the order of evaluation.
func Rules[S any](policies *Policies, stage Stage[S]) []Rule[S] {
	var rules []Rule[S]

	for _, item := range policies.evaluator.Items() {
		if stage.Section(item.rule) != nil {
			rules = append(rules, ruleOf(item, stage))
		}
	}

	return rules
}

// ruleOf returns the rule of item with the section of stage.
func ruleOf[S any](item policyRule, stage Stage[S]) Rule[S] {
	return Rule[S]{
		Name:     item.name,
		Policy:   item.policy,
		Priority: item.rule.Priority,
		Match:    item.rule.Match,
		Section:  stage.Section(item.rule),
	}
}

// MatchingPolicies returns the names of the policies with a rule of any stage that can select entry on any Node.
func MatchingPolicies(
	ctx context.Context,
	policies *Policies,
	entry *incidentv1alpha1.IncidentEntry,
) ([]string, error) {
	matched, _, err := policies.evaluator.Matching(ctx, IncidentService, ruleset.Input{Entry: entry, AnyNode: true}, nil)
	if err != nil {
		return policyNames(matched), fmt.Errorf("failed to match the rules: %w", err)
	}

	return policyNames(matched), nil
}

// AggregatePolicies returns the names of the policies with a rule that can need more than one incident of entryType.
func AggregatePolicies(
	ctx context.Context,
	policies *Policies,
	entryType incidentv1alpha1.IncidentType,
) ([]string, error) {
	input := ruleset.Input{
		Entry:    &incidentv1alpha1.IncidentEntry{Type: entryType},
		AnyNode:  true,
		TypeOnly: true,
	}
	isAggregate := func(_ policyRule, reading celrule.Reading) bool { return reading == celrule.ReadsAggregate }

	matched, _, err := policies.evaluator.Matching(ctx, IncidentService, input, isAggregate)
	if err != nil {
		return policyNames(matched), fmt.Errorf("failed to match the rules: %w", err)
	}

	return policyNames(matched), nil
}

// policyNames returns the names of the policies of the rules, once each, in the order of the names.
func policyNames(policyRules []policyRule) []string {
	var policies []string

	for _, item := range policyRules {
		if !slices.Contains(policies, item.policy) {
			policies = append(policies, item.policy)
		}
	}

	slices.Sort(policies)

	return policies
}
