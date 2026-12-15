package evaluator

import (
	"context"
	"errors"
)

// Specific implementations of the above
type AnyRuleSetEvaluator struct {
	evaluators []RuleEvaluator
	baseRuleSetEvaluator
}

func (anyEval *AnyRuleSetEvaluator) Evaluate(
	ctx context.Context,
	input Input,
) (RuleEvaluationResult, error) {
	var errs []error

	for _, evaluator := range anyEval.evaluators {
		ruleEvaluatedResult, err := evaluateRule(ctx, evaluator, input)
		if ruleEvaluatedResult == RuleEvaluationSuccess {
			return RuleEvaluationSuccess, nil
		}

		if err != nil {
			errs = append(errs, err)
		}
	}

	return RuleEvaluationFailed, errors.Join(errs...)
}

func NewAnyRuleSetEvaluator(evaluators []RuleEvaluator, name string, priority int) *AnyRuleSetEvaluator {
	return &AnyRuleSetEvaluator{
		Name:       name,
		Priority:   priority,
		evaluators: evaluators,
	}
}
