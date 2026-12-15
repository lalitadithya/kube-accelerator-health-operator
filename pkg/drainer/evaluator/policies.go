package evaluator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// drainRuleSet is one rule of a DrainPolicy, with its compiled pod policies.
type drainRuleSet struct {
	name        string
	rule        v1alpha1.DrainRule
	podPolicies *PodPolicyMatcher
}

// Common returns the fields that every rule set has.
func (r drainRuleSet) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: r.name, Priority: int(r.rule.Priority), Match: r.rule.Match}
}

// Policies is the rule sets of the DrainPolicies. The drainer reads them once, when it starts, as the node-drainer
// of NVSentinel reads its configuration: a change of a policy takes effect when the drainer starts again.
type Policies struct {
	ruleSets  []drainRuleSet
	evaluator *ruleset.Evaluator[drainRuleSet]
	// nodeExpressions are the expressions of the Node rules, which the node cache keeps the fields of.
	nodeExpressions []string
	// podLabelKeys are the labels that the selectors of the pod policies read, which the pod cache keeps.
	podLabelKeys []string
}

// LoadPolicies reads the DrainPolicies with reader, which reads from the API server, and compiles their rules and
// their pod policies, in the order of the names of the policies and of their rules. It fails when a rule does not
// compile, or uses what the drainer does not support yet, so the drainer does not start with a policy that it cannot
// apply.
func LoadPolicies(ctx context.Context, reader client.Reader) (*Policies, error) {
	list := &v1alpha1.DrainPolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the DrainPolicies: %w", err)
	}

	slices.SortFunc(list.Items, func(a, b v1alpha1.DrainPolicy) int {
		return strings.Compare(a.Name, b.Name)
	})

	policies := &Policies{}
	labelKeys := map[string]bool{}

	var errs []error

	for _, policy := range list.Items {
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

			for _, r := range slices.Concat(rule.Match.All, rule.Match.Any) {
				if r.Kind == v1alpha1.RuleKindNode {
					policies.nodeExpressions = append(policies.nodeExpressions, r.Expression)
				}
			}
		}
	}

	evaluator, err := ruleset.Compile(policies.ruleSets)
	if err != nil {
		errs = append(errs, fmt.Errorf("compile the rule sets: %w", err))
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to initialize the DrainPolicies: %w", err)
	}

	policies.evaluator = evaluator

	for key := range labelKeys {
		policies.podLabelKeys = append(policies.podLabelKeys, key)
	}

	slices.Sort(policies.podLabelKeys)

	if len(policies.ruleSets) == 0 {
		klog.FromContext(ctx).Info("No DrainPolicy: the drainer drains no node")
	} else {
		klog.FromContext(ctx).Info("Read the DrainPolicies", "ruleSets", evaluator.Names(),
			"podLabelKeys", policies.podLabelKeys)
	}

	return policies, nil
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

	return drainRuleSet{name: policy.Name + "/" + rule.Name, rule: rule, podPolicies: podPolicies}, nil
}

// NodeFields is the pruning set of the node cache: the fields that the Node rules read.
func (p *Policies) NodeFields() nodecache.Keys {
	return informers.NodeFieldsWithRules(p.nodeExpressions)
}

// PodLabelKeys are the labels that the pod cache keeps.
func (p *Policies) PodLabelKeys() []string {
	return slices.Clone(p.podLabelKeys)
}
