package celrule

import (
	"context"
	"fmt"

	"github.com/google/cel-go/cel"
)

// PassIfRule is the passIf expression of a ValidationTest.
type PassIfRule struct {
	// program is the compiled expression.
	program cel.Program
}

// Evaluate evaluates the expression against status: the status of the resource of a run of a test runner.
func (pr *PassIfRule) Evaluate(ctx context.Context, status map[string]any) (bool, error) {
	passed, err := evaluate(ctx, pr.program, map[string]any{
		StatusVar: status,
	})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the passIf expression: %w", err)
	}

	return passed, nil
}
