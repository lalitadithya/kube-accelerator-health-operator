package celrule

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/operators"
	"github.com/google/cel-go/common/types"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Reading tells what an Incident rule reads of an entry.
type Reading int

const (
	// ReadsType is a rule that reads only the type and the selector of an entry, as incident.type == 'NodeFailed'.
	ReadsType Reading = iota

	// ReadsOneIncident is a rule that matches an entry only when one of its incidents alone matches the rule.
	ReadsOneIncident

	// ReadsAggregate is each other rule: it can need more than one incident, or a new incident can stop its match.
	ReadsAggregate
)

// And returns what a && b reads, with r for a and other for b.
func (r Reading) And(other Reading) Reading {
	switch {
	case r == ReadsType:
		return other
	case other == ReadsType:
		return r
	default:
		return ReadsAggregate
	}
}

// Or returns what a || b reads, with r for a and other for b.
func (r Reading) Or(other Reading) Reading {
	return max(r, other)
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

	unknowns := []*cel.AttributePatternType{cel.AttributePattern(IncidentVar).QualString("impact")}
	if entry.Selector == nil {
		unknowns = append(unknowns, cel.AttributePattern(IncidentVar).QualString("selector"))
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

// binding is what a variable of an exists call holds.
type binding int

const (
	// unbound is a name that no exists call binds.
	unbound binding = iota
	// boundImpact is the variable of incident.impact.exists: one impact of the entry.
	boundImpact
)

// scope holds the variables of the exists calls around an expression, by name.
type scope map[string]binding

// with returns a copy of s with name bound to value.
func (s scope) with(name string, value binding) scope {
	inner := maps.Clone(s)
	if inner == nil {
		inner = scope{}
	}

	inner[name] = value

	return inner
}

// entryReading returns what expr reads of the entry.
func (s scope) entryReading(expr ast.Expr) Reading {
	if s.constant(expr) {
		return ReadsType
	}

	if expr.Kind() != ast.CallKind {
		return ReadsAggregate
	}

	call := expr.AsCall()

	switch call.FunctionName() {
	case operators.LogicalAnd:
		return s.entryReading(call.Args()[0]).And(s.entryReading(call.Args()[1]))
	case operators.LogicalOr:
		return s.entryReading(call.Args()[0]).Or(s.entryReading(call.Args()[1]))
	case operators.Exists:
		name, condition, ok := s.impactExists(call)
		if ok && s.with(name, boundImpact).impactReading(condition) != ReadsAggregate {
			return ReadsOneIncident
		}
	}

	return ReadsAggregate
}

// impactReading returns what expr, the condition of incident.impact.exists, reads of one impact.
func (s scope) impactReading(expr ast.Expr) Reading {
	if s.constant(expr) {
		return ReadsType
	}

	if expr.Kind() != ast.CallKind {
		return ReadsAggregate
	}

	call := expr.AsCall()

	switch call.FunctionName() {
	case operators.LogicalAnd:
		return s.impactReading(call.Args()[0]).And(s.impactReading(call.Args()[1]))
	case operators.LogicalOr:
		return s.impactReading(call.Args()[0]).Or(s.impactReading(call.Args()[1]))
	}

	return ReadsAggregate
}

// impactExists returns the variable and the condition of incident.impact.exists(variable, condition).
func (s scope) impactExists(call ast.CallExpr) (string, ast.Expr, bool) {
	args := call.Args()

	isMemberCall := call.IsMemberFunction()
	hasVariable := len(args) == 2 && args[0].Kind() == ast.IdentKind

	if !isMemberCall || !hasVariable {
		return "", nil, false
	}

	if !s.isImpacts(call.Target()) {
		return "", nil, false
	}

	return args[0].AsIdent(), args[1], true
}

// isImpacts reports whether expr is incident.impact, the impacts of the entry.
func (s scope) isImpacts(expr ast.Expr) bool {
	root, path := fieldChain(expr)

	return root == IncidentVar && s[root] == unbound && slices.Equal(path, []string{"impact"})
}

// constant reports whether expr has one value for all the incidents of an entry, of an impact, or of a reason.
func (s scope) constant(expr ast.Expr) bool {
	switch expr.Kind() {
	case ast.LiteralKind:
		return true
	case ast.IdentKind:
		return false
	case ast.SelectKind:
		return s.constantField(expr) || s.constant(expr.AsSelect().Operand())
	case ast.CallKind:
		return s.constantCall(expr.AsCall())
	case ast.ListKind:
		return s.constantAll(expr.AsList().Elements())
	case ast.MapKind:
		return s.constantEntries(expr.AsMap().Entries())
	case ast.UnspecifiedExprKind, ast.ComprehensionKind, ast.StructKind:
		return false
	}

	return false
}

// constantCall reports whether the call has a constant target, if any, and constant arguments.
func (s scope) constantCall(call ast.CallExpr) bool {
	hasConstantTarget := !call.IsMemberFunction() || s.constant(call.Target())

	return hasConstantTarget && s.constantAll(call.Args())
}

// constantAll reports whether each expression of exprs is constant.
func (s scope) constantAll(exprs []ast.Expr) bool {
	for _, expr := range exprs {
		if !s.constant(expr) {
			return false
		}
	}

	return true
}

// constantEntries reports whether each entry of a map literal has a constant key and a constant value.
func (s scope) constantEntries(entries []ast.EntryExpr) bool {
	for _, entry := range entries {
		mapEntry := entry.AsMapEntry()

		if !s.constant(mapEntry.Key()) || !s.constant(mapEntry.Value()) {
			return false
		}
	}

	return true
}

// constantField reports whether the field chain expr is the type or selector of an entry, or a field of an incident.
func (s scope) constantField(expr ast.Expr) bool {
	root, path := fieldChain(expr)
	if root == "" {
		return false
	}

	switch s[root] {
	case boundImpact:
		return slices.Contains([]string{"entity", reasonKey, agentKey}, path[0])
	case unbound:
		return root == IncidentVar && (path[0] == "type" || path[0] == "selector")
	}

	return false
}

// fieldChain returns the name at the root of the chain of field selections expr and the fields from it, or no root.
func fieldChain(expr ast.Expr) (string, []string) {
	var path []string

	for expr.Kind() == ast.SelectKind {
		path = append([]string{expr.AsSelect().FieldName()}, path...)
		expr = expr.AsSelect().Operand()
	}

	if expr.Kind() != ast.IdentKind || len(path) == 0 {
		return "", nil
	}

	return expr.AsIdent(), path
}
