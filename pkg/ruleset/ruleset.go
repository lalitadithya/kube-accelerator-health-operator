// Package ruleset is the core of the rules of the policies: it compiles them,
// and selects the rule that matches. It ports the ruleset package of
// NVSentinel.
//
// A rule set is a named list of conditions and an outcome. The outcome says
// what a stage does when the conditions match. The common fields are name,
// priority, and match. A caller wraps its own rule type, and gives [Compile]
// the common fields through [Entry]. The package pipelinepolicy wraps the
// rules of the PipelinePolicies. The rules of the LifecyclePolicies have the
// same common fields.
//
// [Evaluator.First] selects the rule set that applies to one decision.
package ruleset

import (
	"slices"
	"strings"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// RuleSet is the part of a rule set that is the same in every stage.
// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet
type RuleSet struct {
	Name     string
	Priority int
	Match    v1alpha1.Match
}

// Entry is one rule set as a stage stores it. Common returns the shared fields.
// NVSentinel: commons/pkg/ruleset/ruleset.go: Entry
type Entry interface {
	Common() RuleSet
}

// SortByName sorts policies by name. This order of the rule sets breaks the ties of their priorities.
func SortByName[T any, PT interface {
	*T
	GetName() string
}](policies []T) {
	slices.SortFunc(policies, func(a, b T) int {
		return strings.Compare(PT(&a).GetName(), PT(&b).GetName())
	})
}
