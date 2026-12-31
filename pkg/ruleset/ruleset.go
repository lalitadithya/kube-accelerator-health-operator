package ruleset

import (
	"slices"
	"strings"
)

// SortByName sorts policies by name. This order of the rule sets breaks the ties of their priorities.
func SortByName[T any, PT interface {
	*T
	GetName() string
}](policies []T) {
	slices.SortFunc(policies, func(policy, otherPolicy T) int {
		return strings.Compare(PT(&policy).GetName(), PT(&otherPolicy).GetName())
	})
}
