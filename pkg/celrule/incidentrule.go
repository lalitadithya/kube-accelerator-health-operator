package celrule

import (
	"context"
	"fmt"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// IncidentRule is a compiled Incident rule.
// NVSentinel: commons/pkg/celrule/celrule.go: HealthEventRule
type IncidentRule struct {
	// expression is the source of the rule.
	expression string
	// program is the compiled rule.
	program cel.Program
}

// Evaluate evaluates the rule against entry, one entry of an Incident, as the rule view of the entry.
// NVSentinel: commons/pkg/celrule/celrule.go: HealthEventRule.Evaluate
func (ir *IncidentRule) Evaluate(ctx context.Context, entry *incidentv1alpha1.IncidentEntry) (bool, error) {
	matched, err := evaluate(ctx, ir.program, map[string]any{IncidentVar: entryView(entry)})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the Incident rule: %w", err)
	}

	return matched, nil
}

// Reading returns what the rule reads of an entry, from a parse with no macros, so that exists stays a call.
func (ir *IncidentRule) Reading() Reading {
	env, err := cel.NewEnv(cel.ClearMacros())
	if err != nil {
		return ReadsAggregate
	}

	parsed, issues := env.Parse(ir.expression)
	if issues != nil && issues.Err() != nil {
		return ReadsAggregate
	}

	return scope{}.entryReading(parsed.NativeRep().Expr())
}

// EvaluateType reports whether an entry with the type of entry, and its selector when set, can match the rule.
func (ir *IncidentRule) EvaluateType(ctx context.Context, entry *incidentv1alpha1.IncidentEntry) (bool, error) {
	env, checked, err := typeCheck(IncidentVar, ir.expression)
	if err != nil {
		return false, fmt.Errorf("failed to check the Incident rule: %w", err)
	}

	program, err := env.Program(checked, append(ProgramOptions(), cel.EvalOptions(cel.OptPartialEval))...)
	if err != nil {
		return false, fmt.Errorf("failed to compile the Incident rule: %w", err)
	}

	typeView := entryView(&incidentv1alpha1.IncidentEntry{Type: entry.Type, Selector: entry.Selector})

	unknowns := []*cel.AttributePatternType{cel.AttributePattern(IncidentVar).QualString(impactKey)}
	if entry.Selector == nil {
		unknowns = append(unknowns, cel.AttributePattern(IncidentVar).QualString(selectorKey))
	}

	activation, err := cel.PartialVars(map[string]any{IncidentVar: typeView}, unknowns...)
	if err != nil {
		return false, fmt.Errorf("failed to create the activation: %w", err)
	}

	out, _, err := program.ContextEval(ctx, activation)
	if err != nil {
		return false, fmt.Errorf("failed to run the expression: %w", err)
	}

	if types.IsUnknown(out) {
		return true, nil
	}

	result, ok := out.Value().(bool)
	if !ok {
		return false, fmt.Errorf("expression did not return a boolean: %v", out)
	}

	return result, nil
}
