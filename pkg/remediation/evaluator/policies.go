// Package evaluator decides the remediation of a node with the rules of the RemediationPolicies, in place of the stop
// rule sets of fault-remediation. It does not read the tests of the rules: the revalidation stage reads them.
package evaluator

import (
	"context"
	"fmt"
	"maps"

	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediationpolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// stopped reports whether the rule set stops the remediation, as remediation.stop does in fault-remediation. A rule
// with no remediate field remediates, which is the default of the API.
func stopped(r remediationpolicy.RuleSet) bool {
	return r.Rule.Remediate != nil && !*r.Rule.Remediate
}

// Policies holds the rule sets of the RemediationPolicies. The remediation controller reads them once, when it starts,
// as fault-remediation reads its configuration. A change of a policy takes effect at the next start.
type Policies struct {
	ruleSets  map[string]remediationpolicy.RuleSet
	evaluator *ruleset.Evaluator[remediationpolicy.RuleSet]
	// order is the place of each rule set in the order of evaluation: the highest priority first.
	order map[string]int
}

// LoadPolicies reads the RemediationPolicies from the API server with reader, and compiles their rules. It fails when a
// rule does not compile, so the controller does not start with a policy that it cannot apply.
func LoadPolicies(ctx context.Context, reader client.Reader) (*Policies, error) {
	ruleSets, evaluator, err := remediationpolicy.Load(ctx, reader,
		func(v1alpha1.RemediationRule) bool { return true })
	if err != nil {
		return nil, fmt.Errorf("failed to initialize the RemediationPolicies: %w", err)
	}

	policies := &Policies{ruleSets: map[string]remediationpolicy.RuleSet{}, evaluator: evaluator,
		order: map[string]int{}}

	for _, ruleSet := range ruleSets {
		policies.ruleSets[ruleSet.Name] = ruleSet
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

// Parameters returns the parameters of the recorded rule set ruleSet, for its RemediationRequest. ok is false when the
// RemediationPolicies no longer have the rule set, for example after a change of a policy and a restart.
func (p *Policies) Parameters(ruleSet string) (parameters map[string]string, ok bool) {
	recorded, ok := p.ruleSets[ruleSet]
	if !ok {
		return nil, false
	}

	return maps.Clone(recorded.Rule.Parameters), true
}
