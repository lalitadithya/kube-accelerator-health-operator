package pipelinepolicy

import (
	"context"
	"errors"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// The stages of the pipeline: the type parameter of each Stage is the type of its policy.
var (
	// Quarantine gives the quarantine policy of a rule.
	Quarantine = Stage[incidentv1alpha1.QuarantinePolicy]{
		Name: "quarantine",
		Policy: func(rule *incidentv1alpha1.PipelineRule) *incidentv1alpha1.QuarantinePolicy {
			return rule.Quarantine
		},
	}
	// Drain gives the drain policy of a rule.
	Drain = Stage[incidentv1alpha1.DrainPolicy]{
		Name: "drainer",
		Policy: func(rule *incidentv1alpha1.PipelineRule) *incidentv1alpha1.DrainPolicy {
			return rule.Drain
		},
	}
	// LogCollection gives the log collection policy of a rule.
	LogCollection = Stage[incidentv1alpha1.LogCollectionPolicy]{
		Name: "logcollector",
		Policy: func(rule *incidentv1alpha1.PipelineRule) *incidentv1alpha1.LogCollectionPolicy {
			return rule.LogCollection
		},
	}
	// Remediation gives the remediation policy of a rule.
	Remediation = Stage[incidentv1alpha1.RemediationPolicy]{
		Name: "remediation",
		Policy: func(rule *incidentv1alpha1.PipelineRule) *incidentv1alpha1.RemediationPolicy {
			return rule.Remediation
		},
	}
	// Revalidation gives the revalidation policy of a rule.
	Revalidation = Stage[incidentv1alpha1.RevalidationPolicy]{
		Name: "revalidation",
		Policy: func(rule *incidentv1alpha1.PipelineRule) *incidentv1alpha1.RevalidationPolicy {
			return rule.Revalidation
		},
	}
)

// Policies holds the rules and the circuit breakers of the PipelinePolicies that Load read.
type Policies struct {
	// items holds the PipelinePolicies in the order of their names.
	items []incidentv1alpha1.PipelinePolicy
	// evaluator holds the compiled rules in the order of evaluation.
	evaluator *ruleset.Evaluator[policyRule]
}

// Load reads the PipelinePolicies with reader and compiles each rule, or fails on a bad rule or a rule name in two.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: Load
func Load(ctx context.Context, reader client.Reader) (*Policies, error) {
	list := &incidentv1alpha1.PipelinePolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the PipelinePolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	var policyRules []policyRule

	var errs []error

	policyOfRule := map[string]string{}

	for i := range list.Items {
		policy := &list.Items[i]

		for j := range policy.Spec.Rules {
			rule := &policy.Spec.Rules[j]

			if otherPolicy, found := policyOfRule[rule.Name]; found {
				errs = append(errs, fmt.Errorf(
					"the rule %s is in the PipelinePolicies %s and %s: %w",
					rule.Name,
					otherPolicy,
					policy.Name,
					sharederrors.ErrInvalid,
				))

				continue
			}

			policyOfRule[rule.Name] = policy.Name
			policyRules = append(policyRules, policyRule{name: rule.Name, policyName: policy.Name, rule: rule})
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to check the rule names of the PipelinePolicies: %w", err)
	}

	evaluator, err := ruleset.Compile(policyRules)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the PipelinePolicies: %w", err)
	}

	if err := checkRules(policyRules); err != nil {
		return nil, fmt.Errorf("failed to check the rules of the PipelinePolicies: %w", err)
	}

	if len(policyRules) == 0 {
		klog.FromContext(ctx).Info("No rule in the PipelinePolicies: the stages act on no node")
	} else {
		klog.FromContext(ctx).Info("Read the PipelinePolicies", "policies", len(list.Items), "rules", len(policyRules))
	}

	return &Policies{items: list.Items, evaluator: evaluator}, nil
}

// checkRules returns an error for each Node rule that reads a field outside the cache, and each bad quarantine taint.
func checkRules(policyRules []policyRule) error {
	var errs []error

	for _, item := range policyRules {
		for _, rule := range slices.Concat(item.rule.Match.All, item.rule.Match.Any) {
			if rule.Kind == incidentv1alpha1.RuleKindNode {
				errs = append(errs, checkNodeRule(item.name, rule.Expression))
			}
		}

		if item.rule.Quarantine != nil && item.rule.Quarantine.Taint != nil {
			errs = append(errs, checkTaint(item.name, item.rule.Quarantine.Taint))
		}
	}

	return errors.Join(errs...)
}

// checkNodeRule returns an error when the Node rule expression of the rule name reads a field outside the cache.
func checkNodeRule(name, expression string) error {
	uncached, err := celrule.UncachedPipelineField(expression)
	if err != nil {
		return fmt.Errorf("failed to check the fields that the rule %s reads: %w", name, err)
	}

	if uncached != "" {
		return fmt.Errorf(
			"the rule %s reads %s, and the cache keeps only the metadata, the spec and the condition %s of a Node",
			name,
			uncached,
			incidentv1alpha1.NodeConditionNewNodeValidated,
		)
	}

	return nil
}

// checkTaint returns an error for each part of the quarantine taint of the rule name that a Node refuses.
func checkTaint(name string, taint *corev1.Taint) error {
	var errs []error

	for _, msg := range validation.IsQualifiedName(taint.Key) {
		errs = append(errs, fmt.Errorf("the quarantine taint of rule %s has the key %q: %s", name, taint.Key, msg))
	}

	for _, msg := range validation.IsValidLabelValue(taint.Value) {
		errs = append(errs, fmt.Errorf("the quarantine taint of rule %s has the value %q: %s", name, taint.Value, msg))
	}

	return errors.Join(errs...)
}

// CheckTests returns an error for each test of a revalidation policy of no file, of a Pod, or of more than one node.
func CheckTests(policies *Policies, tests map[string]*incidentv1alpha1.ValidationTest) error {
	var errs []error

	for _, rule := range Rules(policies, Revalidation) {
		for _, test := range rule.Policy.Tests {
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

			if validationTest.Spec.MinimumNodesPerBatch > 1 {
				errs = append(errs, fmt.Errorf(
					"the revalidation of rule %s names the ValidationTest %s, which needs %d nodes in a run, and a "+
						"revalidation runs on one node",
					rule.Name,
					test.Name,
					validationTest.Spec.MinimumNodesPerBatch,
				))
			}
		}
	}

	return errors.Join(errs...)
}

// CheckRunnable returns an error for each test of a revalidation policy that the validation controller cannot run.
func CheckRunnable(policies *Policies, tests *validationtests.Tests) error {
	var errs []error

	for _, rule := range Rules(policies, Revalidation) {
		for _, test := range rule.Policy.Tests {
			if _, reason := tests.Get(test.Name); reason != "" {
				errs = append(errs, fmt.Errorf(
					"the revalidation of rule %s names the ValidationTest %s, which the validation controller cannot "+
						"run: %s",
					rule.Name,
					test.Name,
					reason,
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

// InitStage adds the series of the metrics of the rule sets of stage at 0, for each rule with the policy of stage.
func InitStage[S any](policies *Policies, stage Stage[S]) {
	policies.evaluator.InitStage(stage.Name, func(item policyRule) bool { return stage.Policy(item.rule) != nil })
}

// InitIncidentService adds the series of the metrics of the rule sets of the incident service at 0, for each rule.
func InitIncidentService(policies *Policies) {
	policies.evaluator.InitStage(sharedtypes.IncidentService, func(policyRule) bool { return true })
}

// Decide returns the first rule with the policy of stage that matches entry on node, or a rule with no policy.
func Decide[S any](
	ctx context.Context,
	policies *Policies,
	stage Stage[S],
	entry *incidentv1alpha1.IncidentEntry,
	node *corev1.Node,
) (Rule[S], error) {
	input := ruleset.Input{Entry: entry, Node: node}
	hasPolicy := func(item policyRule) bool { return stage.Policy(item.rule) != nil }

	winner, matched, err := policies.evaluator.First(ctx, stage.Name, input, hasPolicy)
	if err != nil {
		err = fmt.Errorf("failed to evaluate the rules: %w", err)
	}

	if !matched {
		return Rule[S]{}, err
	}

	return ruleOf(winner, stage), err
}

// Rules returns the rules that have the policy of stage, in the order of evaluation.
func Rules[S any](policies *Policies, stage Stage[S]) []Rule[S] {
	var rules []Rule[S]

	for _, item := range policies.evaluator.Items() {
		if stage.Policy(item.rule) != nil {
			rules = append(rules, ruleOf(item, stage))
		}
	}

	return rules
}

// ruleOf returns the rule of item with the policy of stage.
func ruleOf[S any](item policyRule, stage Stage[S]) Rule[S] {
	return Rule[S]{
		Name:     item.name,
		Priority: item.rule.Priority,
		Match:    item.rule.Match,
		Policy:   stage.Policy(item.rule),
	}
}

// MatchingPolicies returns the names of the policies with a rule of any stage that can select entry on any Node.
func MatchingPolicies(
	ctx context.Context,
	policies *Policies,
	entry *incidentv1alpha1.IncidentEntry,
) ([]string, error) {
	matched, _, err := policies.evaluator.Matching(
		ctx,
		sharedtypes.IncidentService,
		ruleset.Input{Entry: entry, AnyNode: true},
		nil,
	)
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

	matched, _, err := policies.evaluator.Matching(ctx, sharedtypes.IncidentService, input, isAggregate)
	if err != nil {
		return policyNames(matched), fmt.Errorf("failed to match the rules: %w", err)
	}

	return policyNames(matched), nil
}

// policyNames returns the names of the policies of the rules, once each, in the order of the names.
func policyNames(policyRules []policyRule) []string {
	var policies []string

	for _, item := range policyRules {
		if !slices.Contains(policies, item.policyName) {
			policies = append(policies, item.policyName)
		}
	}

	slices.Sort(policies)

	return policies
}
