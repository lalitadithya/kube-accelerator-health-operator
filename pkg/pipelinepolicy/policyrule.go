package pipelinepolicy

import (
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// policyRule is a rule of the PipelinePolicies as the package ruleset compiles it.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: RemediationRuleSet
type policyRule struct {
	// name is the name of the rule, which no other PipelinePolicy has.
	name string
	// policyName is the name of the PipelinePolicy.
	policyName string
	// rule is the rule in the PipelinePolicy.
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
