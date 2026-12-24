package ruleset

import (
	"slices"
	"strings"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// RuleSet is the part of a rule set that is the same in every stage.
// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet
type RuleSet struct {
	// Name is the name of the rule set.
	Name string
	// Priority is the priority of the rule set: a higher priority comes first.
	Priority int
	// Match is the match list of the rule set.
	Match incidentv1alpha1.Match
	// CriteriaFunctions gives the Node rules of the rule set the functions of celrule.CriteriaOptions.
	CriteriaFunctions bool
}

// Item is one rule set as a stage stores it.
// NVSentinel: commons/pkg/ruleset/ruleset.go: Entry
type Item interface {
	// Common returns the fields that every rule set has.
	Common() RuleSet
}

// SortByName sorts policies by name. This order of the rule sets breaks the ties of their priorities.
func SortByName[T any, PT interface {
	*T
	GetName() string
}](policies []T) {
	slices.SortFunc(policies, func(policy, otherPolicy T) int {
		return strings.Compare(PT(&policy).GetName(), PT(&otherPolicy).GetName())
	})
}
