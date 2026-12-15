// Package evaluator decides the remediation of a node with the rule sets of the RemediationPolicies. It holds the
// ruleSets of the configuration of the fault-remediation of NVSentinel, which stop the remediation of the faults that
// they match, as rules of the RemediationPolicies.
package evaluator

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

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
// controller does not start with a policy that it cannot apply. The tests of the rules are for the validation of the
// node after its remediation: the controller names them in a ValidationRequest, and the lifecycle controller checks
// that they exist.
func LoadPolicies(ctx context.Context, reader client.Reader) (*Policies, error) {
	list := &v1alpha1.RemediationPolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the RemediationPolicies: %w", err)
	}

	slices.SortFunc(list.Items, func(a, b v1alpha1.RemediationPolicy) int {
		return strings.Compare(a.Name, b.Name)
	})

	var ruleSets []remediationRuleSet

	for _, policy := range list.Items {
		for _, rule := range policy.Spec.Rules {
			ruleSets = append(ruleSets, remediationRuleSet{name: policy.Name + "/" + rule.Name, rule: rule})
		}
	}

	evaluator, err := ruleset.Compile(ruleSets)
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

// Parameters returns the parameters of the recorded rule set ruleSet, for its RemediationRequest. ok is false when
// the RemediationPolicies no longer have the rule set, for example after a change of a policy and a restart.
func (p *Policies) Parameters(ruleSet string) (parameters map[string]string, ok bool) {
	recorded, ok := p.ruleSets[ruleSet]
	if !ok {
		return nil, false
	}

	return maps.Clone(recorded.rule.Parameters), true
}

// Tests returns the ValidationTests of the recorded rule set ruleSet, which the node passes after its remediation. ok
// is false when the RemediationPolicies no longer have the rule set. It holds the tests of the validation rule sets of
// the fault-quarantine of NVSentinel: the rule set that decided the remediation gives them, so the tests need no
// evaluation of their own.
func (p *Policies) Tests(ruleSet string) (tests []v1alpha1.ValidationTestReference, ok bool) {
	recorded, ok := p.ruleSets[ruleSet]
	if !ok {
		return nil, false
	}

	return slices.Clone(recorded.rule.Tests), true
}
