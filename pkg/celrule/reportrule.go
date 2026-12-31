package celrule

import (
	"context"
	"fmt"

	"github.com/google/cel-go/cel"
)

// ReportRule is the when expression of an override rule of the incident service.
// NVSentinel: commons/pkg/celevent/celevent.go: Filter
type ReportRule struct {
	// program is the compiled expression.
	program cel.Program
}

// Evaluate evaluates the expression against report: an incident of a call as ReportView returns it.
// NVSentinel: commons/pkg/celevent/celevent.go: Filter.Matches
func (rr *ReportRule) Evaluate(ctx context.Context, report map[string]any) (bool, error) {
	matched, err := evaluate(ctx, rr.program, map[string]any{ReportVar: report})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the when expression: %w", err)
	}

	return matched, nil
}
