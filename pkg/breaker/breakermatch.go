package breaker

import (
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// breakerMatch is the match of the rule of a breaker as package ruleset compiles it.
type breakerMatch struct {
	// name is the name of the rule, such as gpu-failures.
	name string

	// match is the match of the rule.
	match incidentv1alpha1.Match
}

// Common returns the fields that every rule set has.
func (m breakerMatch) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: m.name, Match: m.match}
}
