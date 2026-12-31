package ruleset

import (
	"cmp"
	"context"
	"fmt"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// compiledRuleSet is a rule set with its compiled rules.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRuleSet
type compiledRuleSet[T Item] struct {
	// item is the rule set as the caller stores it.
	item T
	// name is the name of the rule set.
	name string
	// all holds the compiled rules of the all list.
	all []compiledRule
	// any holds the compiled rules of the any list.
	any []compiledRule

	// reading is what the rule set reads of an entry.
	reading celrule.Reading
}

// matches gives the result of && in CEL for the all list when it has rules, else of || for the any list.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRuleSet.matches
// NVSentinel: commons/pkg/ruleset/evaluate.go: evaluateAll
// NVSentinel: commons/pkg/ruleset/evaluate.go: evaluateAny
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule.evaluate
func (r compiledRuleSet[T]) matches(ctx context.Context, input Input) (bool, error) {
	rules, all := r.all, true
	if len(rules) == 0 {
		rules, all = r.any, false
	}

	var firstErr error

	for _, rule := range rules {
		isMatch, err := rule.evaluate(ctx, input)
		if err != nil {
			firstErr = cmp.Or(firstErr, fmt.Errorf("failed to evaluate %s: %w", rule.path, err))

			continue
		}

		if isMatch != all {
			return isMatch, nil
		}
	}

	if firstErr != nil {
		return false, firstErr
	}

	return all, nil
}
