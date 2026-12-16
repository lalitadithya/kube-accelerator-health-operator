// Package ruleset holds the shared rule set schema for the quarantine, the
// drain and the remediation stages, as the ruleset package of NVSentinel does
// for node-drainer and fault-remediation.
//
// A rule set is a named list of conditions plus an outcome. The outcome says
// what that stage does when the conditions match. The common fields are name,
// priority, and match. A stage wraps its own rule type, and gives Compile the
// common fields with Common.
//
// Compile and Evaluate select the rule set that applies to one decision, and
// Matching selects every rule set that matches.
package ruleset

import (
	"slices"
	"strings"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// RuleSet is the part of a rule set that is the same in every stage.
type RuleSet struct {
	Name     string
	Priority int
	Match    v1alpha1.Match
}

// Entry is one rule set as a stage stores it. Common returns the shared fields.
type Entry interface {
	Common() RuleSet
}

// SortByName sorts policies by their names: the order of the rule sets of the policies, which breaks the ties of their
// priorities.
func SortByName[T any, PT interface {
	*T
	GetName() string
}](policies []T) {
	slices.SortFunc(policies, func(a, b T) int {
		return strings.Compare(PT(&a).GetName(), PT(&b).GetName())
	})
}
