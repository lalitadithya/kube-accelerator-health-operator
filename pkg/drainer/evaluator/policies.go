package evaluator

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// drainRuleSet is one rule of a DrainPolicy, with its compiled pod policies. Its pod policies replace the drain outcome
// of NVSentinel.
// NVSentinel: node-drainer/pkg/config/rule_sets.go: DrainRuleSet
type drainRuleSet struct {
	name        string
	rule        v1alpha1.DrainRule
	podPolicies *PodPolicyMatcher
}

// Common returns the fields that every rule set has.
// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet.Common
func (r drainRuleSet) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: r.name, Priority: int(r.rule.Priority), Match: r.rule.Match}
}

// Policies holds the rule sets of the DrainPolicies. The drainer reads them once, at startup, as node-drainer reads
// its configuration. A policy change takes effect at the next start of the drainer.
type Policies struct {
	ruleSets  []drainRuleSet
	evaluator *ruleset.Evaluator[drainRuleSet]
	// nodeExpressions are the expressions of the Node rules. The node cache keeps the fields that they read.
	nodeExpressions []string
	// podLabelKeys are the pod labels that the selectors of the pod policies read. The pod cache keeps only these
	// labels.
	podLabelKeys []string
}

// LoadPolicies reads the DrainPolicies from the API server with reader, and compiles their rules and pod policies.
// The rule sets keep the order of the policy names, and of the rules in each policy: this order breaks the ties of
// the priorities. LoadPolicies fails when a rule does not compile, or uses a feature that the drainer does not support
// yet. So the drainer never starts with a policy that it cannot apply.
func LoadPolicies(ctx context.Context, reader client.Reader) (*Policies, error) {
	list := &v1alpha1.DrainPolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the DrainPolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	policies, errs := compileRuleSets(list.Items)

	evaluator, err := ruleset.Compile(policies.ruleSets)
	if err != nil {
		errs = append(errs, fmt.Errorf("compile the rule sets: %w", err))
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to initialize the DrainPolicies: %w", err)
	}

	policies.evaluator = evaluator

	if len(policies.ruleSets) == 0 {
		klog.FromContext(ctx).Info("No DrainPolicy: the drainer drains no node")
	} else {
		klog.FromContext(ctx).Info("Read the DrainPolicies", "ruleSets", evaluator.Names(),
			"podLabelKeys", policies.podLabelKeys)
	}

	return policies, nil
}

// compileRuleSets compiles the rules of the policies. It collects the Node expressions and the pod labels that the
// rules read. It returns an error for each rule that does not compile.
func compileRuleSets(items []v1alpha1.DrainPolicy) (*Policies, []error) {
	policies := &Policies{}
	labelKeys := map[string]bool{}

	var errs []error

	for _, policy := range items {
		for _, rule := range policy.Spec.Rules {
			ruleSet, err := compileRuleSet(policy, rule)
			if err != nil {
				errs = append(errs, fmt.Errorf("DrainPolicy %s: rule %s: %w", policy.Name, rule.Name, err))

				continue
			}

			policies.ruleSets = append(policies.ruleSets, ruleSet)

			for _, key := range ruleSet.podPolicies.LabelKeys() {
				labelKeys[key] = true
			}

			// NVSentinel: node-drainer/pkg/config/rule_sets.go: NodeRuleExpressions
			// NVSentinel: node-drainer/pkg/config/rule_sets.go: rulesOfKind
			for _, r := range slices.Concat(rule.Match.All, rule.Match.Any) {
				if r.Kind == v1alpha1.RuleKindNode {
					policies.nodeExpressions = append(policies.nodeExpressions, r.Expression)
				}
			}
		}
	}

	for key := range labelKeys {
		policies.podLabelKeys = append(policies.podLabelKeys, key)
	}

	slices.Sort(policies.podLabelKeys)

	return policies, errs
}

// compileRuleSet compiles the pod policies of one rule.
func compileRuleSet(policy v1alpha1.DrainPolicy, rule v1alpha1.DrainRule) (drainRuleSet, error) {
	if rule.PodScope == v1alpha1.PodScopeDevicePods {
		return drainRuleSet{}, errors.New("podScope DevicePods is not supported yet")
	}

	podPolicies, err := CompilePodDrainPolicies(rule.PodPolicies)
	if err != nil {
		return drainRuleSet{}, err
	}

	return drainRuleSet{name: v1alpha1.RuleSetName(policy.Name, rule.Name), rule: rule, podPolicies: podPolicies}, nil
}

// NodeFields returns the Node fields that the Node rules read. The node cache keeps only these fields.
func (p *Policies) NodeFields() nodecache.Keys {
	return informers.NodeFieldsWithRules(p.nodeExpressions)
}

// PodLabelKeys returns the pod labels that the pod cache keeps.
func (p *Policies) PodLabelKeys() []string {
	return slices.Clone(p.podLabelKeys)
}
