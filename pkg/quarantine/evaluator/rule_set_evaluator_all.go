package evaluator

import (
	"context"
	"errors"
)

type AllRuleSetEvaluator struct {
	evaluators []RuleEvaluator
	baseRuleSetEvaluator
}

func (allEval *AllRuleSetEvaluator) Evaluate(
	ctx context.Context,
	input Input,
) (RuleEvaluationResult, error) {
	var errs []error

	for _, evaluator := range allEval.evaluators {
		ruleEvaluatedResult, err := evaluateRule(ctx, evaluator, input)
		if err != nil {
			errs = append(errs, err)
		}

		if ruleEvaluatedResult != RuleEvaluationSuccess {
			return ruleEvaluatedResult, errors.Join(errs...)
		}
	}

	return RuleEvaluationSuccess, errors.Join(errs...)
}

func NewAllRuleSetEvaluator(evaluators []RuleEvaluator, name string, priority int) *AllRuleSetEvaluator {
	return &AllRuleSetEvaluator{
		Name:       name,
		Priority:   priority,
		evaluators: evaluators,
	}
}
