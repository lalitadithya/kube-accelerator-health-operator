package ruleset

import (
	"fmt"
)

// EvaluationError reports the rule set whose evaluation failed, which could have won.
// NVSentinel: commons/pkg/ruleset/evaluate.go: EvaluationError
type EvaluationError struct {
	// RuleSet is the name of the rule set.
	RuleSet string
	// Err is the error of the evaluation.
	Err error
}

// Error returns the message of Err, with the name of the rule set.
// NVSentinel: commons/pkg/ruleset/evaluate.go: EvaluationError.Error
func (e *EvaluationError) Error() string {
	return fmt.Sprintf("failed to evaluate rule set %q: %v", e.RuleSet, e.Err)
}

// Unwrap returns Err, for errors.Is and errors.As.
// NVSentinel: commons/pkg/ruleset/evaluate.go: EvaluationError.Unwrap
func (e *EvaluationError) Unwrap() error { return e.Err }
