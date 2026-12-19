package celrule

// This file tells what an Incident rule reads of a failure. A failure collects the incidents of one type of a node:
// each impact has the reasons of its entity. The incident service drops an incident that no rule can select. Thus it
// must know whether a rule can need more than one incident of a failure.

import (
	"fmt"
	"maps"
	"slices"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/operators"
	"cel.dev/cel-go/common/types"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Reading tells what an Incident rule reads of a failure.
type Reading int

const (
	// ReadsType is a rule that reads only the type and the status of the failure, such as
	// incident.type == 'NodeFailed'. Each incident of the failure gives the result of the failure.
	ReadsType Reading = iota

	// ReadsOneIncident is a rule that matches a failure when one of its incidents matches it alone, and only then.
	// The failure of one incident alone has the entity and the reason of the incident. Such a rule reads the impacts
	// only with exists, and each impact by its selector and by one reason. An example is
	// incident.impact.exists(i, 'GpuXidError' in i.reasons).
	ReadsOneIncident

	// ReadsAggregate is each other rule. It can need more than one incident of a failure, such as a count of the
	// impacts, or two reasons of one impact. Or a new incident can stop its match, as with a negation, the message
	// or the recovery ladder. A form that the package does not know is also ReadsAggregate.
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

// Reading returns what the rule reads of a failure. It parses the expression with no macros, so that exists stays a
// call.
func (ir *IncidentRule) Reading() Reading {
	env, err := cel.NewEnv(cel.ClearMacros())
	if err != nil {
		return ReadsAggregate
	}

	parsed, issues := env.Parse(ir.expression)
	if issues != nil && issues.Err() != nil {
		return ReadsAggregate
	}

	return scope{}.failure(parsed.NativeRep().Expr())
}

// EvaluateType evaluates the rule against the type and the status of entry. The impacts and the message are not
// known, so the result tells whether a failure of the type can match the rule: a result that needs them is true. It
// compiles the rule again, so a caller uses it when it starts, not for each request.
func (ir *IncidentRule) EvaluateType(entry *v1alpha1.IncidentEntry) (bool, error) {
	env, checked, err := typeCheck(IncidentVar, ir.expression)
	if err != nil {
		return false, &EvaluationError{err: err}
	}

	program, err := env.Program(checked, cel.EvalOptions(cel.OptPartialEval))
	if err != nil {
		return false, &EvaluationError{err: fmt.Errorf("failed to compile expression: %w", err)}
	}

	// The unknown fields have a value, so that a test such as 'impact' in incident finds them.
	failure := map[string]any{"type": string(entry.Type), "status": string(entry.Status), "impact": []any{},
		"message": ""}

	activation, err := cel.PartialVars(map[string]any{IncidentVar: failure},
		cel.AttributePattern(IncidentVar).QualString("impact"), cel.AttributePattern(IncidentVar).QualString("message"))
	if err != nil {
		return false, &EvaluationError{err: fmt.Errorf("failed to create the activation: %w", err)}
	}

	out, _, err := program.Eval(activation)
	if err != nil {
		return false, &EvaluationError{err: fmt.Errorf("failed to evaluate expression: %w", err)}
	}

	if types.IsUnknown(out) {
		return true, nil
	}

	result, ok := out.Value().(bool)
	if !ok {
		return false, &EvaluationError{err: fmt.Errorf("expression did not return a boolean: %v", out)}
	}

	return result, nil
}

// binding is what a variable of an exists call holds.
type binding int

const (
	// unbound is a name that no exists call binds.
	unbound binding = iota
	// boundImpact is the variable of incident.impact.exists: one impact of the failure.
	boundImpact
	// boundReason is the variable of i.reasons.exists, with i an impact: one reason of the impact.
	boundReason
)

// scope holds the variables of the exists calls around an expression, by name.
type scope map[string]binding

// with returns a copy of s with name bound to b.
func (s scope) with(name string, b binding) scope {
	inner := maps.Clone(s)
	if inner == nil {
		inner = scope{}
	}

	inner[name] = b

	return inner
}

// failure returns what e reads of the failure.
func (s scope) failure(e ast.Expr) Reading {
	if s.constant(e) {
		return ReadsType
	}

	if e.Kind() != ast.CallKind {
		return ReadsAggregate
	}

	call := e.AsCall()

	switch call.FunctionName() {
	case operators.LogicalAnd:
		return s.failure(call.Args()[0]).And(s.failure(call.Args()[1]))
	case operators.LogicalOr:
		return s.failure(call.Args()[0]).Or(s.failure(call.Args()[1]))
	case operators.Exists:
		name, condition, ok := s.exists(call, s.isImpacts)
		if ok && s.with(name, boundImpact).impact(condition) != ReadsAggregate {
			return ReadsOneIncident
		}
	}

	return ReadsAggregate
}

// impact returns what e, the condition of incident.impact.exists, reads of one impact. ReadsType is a condition on
// the selector alone, and ReadsOneIncident is a condition on one reason of the impact.
func (s scope) impact(e ast.Expr) Reading {
	if s.constant(e) {
		return ReadsType
	}

	if e.Kind() != ast.CallKind {
		return ReadsAggregate
	}

	call := e.AsCall()

	switch call.FunctionName() {
	case operators.LogicalAnd:
		return s.impact(call.Args()[0]).And(s.impact(call.Args()[1]))
	case operators.LogicalOr:
		return s.impact(call.Args()[0]).Or(s.impact(call.Args()[1]))
	case operators.In, operators.Exists:
		if s.oneReason(call) {
			return ReadsOneIncident
		}
	}

	return ReadsAggregate
}

// oneReason reports whether the call tests one reason of a bound impact: c in i.reasons with a constant c, or
// i.reasons.exists(r, c) with a condition c that is constant for each reason r.
func (s scope) oneReason(call ast.CallExpr) bool {
	if call.FunctionName() == operators.In {
		return s.isReasons(call.Args()[1]) && s.constant(call.Args()[0])
	}

	name, condition, ok := s.exists(call, s.isReasons)

	return ok && s.with(name, boundReason).constant(condition)
}

// exists returns the variable and the condition of a call target.exists(variable, condition), when isTarget accepts
// its target.
func (s scope) exists(call ast.CallExpr, isTarget func(ast.Expr) bool) (string, ast.Expr, bool) {
	args := call.Args()
	if !call.IsMemberFunction() || len(args) != 2 || args[0].Kind() != ast.IdentKind || !isTarget(call.Target()) {
		return "", nil, false
	}

	return args[0].AsIdent(), args[1], true
}

// isImpacts reports whether e is incident.impact, the impacts of the failure.
func (s scope) isImpacts(e ast.Expr) bool {
	root, path := fieldChain(e)

	return root == IncidentVar && s[root] == unbound && slices.Equal(path, []string{"impact"})
}

// isReasons reports whether e is the reasons of a bound impact.
func (s scope) isReasons(e ast.Expr) bool {
	root, path := fieldChain(e)

	return root != "" && s[root] == boundImpact && slices.Equal(path, []string{"reasons"})
}

// constant reports whether e has one value for all the incidents of a failure, or of an impact, or of a reason. It
// reads only literals, incident.type, incident.status, the selector of a bound impact, and a bound reason, with any
// function of them.
func (s scope) constant(e ast.Expr) bool {
	switch e.Kind() {
	case ast.LiteralKind:
		return true
	case ast.IdentKind:
		return s[e.AsIdent()] == boundReason
	case ast.SelectKind:
		return s.constantField(e)
	case ast.CallKind:
		return s.constantCall(e.AsCall())
	case ast.ListKind:
		return every(e.AsList().Elements(), s.constant)
	case ast.MapKind:
		return every(e.AsMap().Entries(), s.constantEntry)
	case ast.UnspecifiedExprKind, ast.ComprehensionKind, ast.StructKind:
		return false
	}

	return false
}

// constantCall reports whether the call has a constant target, if any, and constant arguments.
func (s scope) constantCall(call ast.CallExpr) bool {
	return (!call.IsMemberFunction() || s.constant(call.Target())) && every(call.Args(), s.constant)
}

// constantEntry reports whether the entry of a map literal has a constant key and a constant value.
func (s scope) constantEntry(entry ast.EntryExpr) bool {
	return s.constant(entry.AsMapEntry().Key()) && s.constant(entry.AsMapEntry().Value())
}

// constantField reports whether the field chain e is constant: incident.type or incident.status, the selector of a
// bound impact, or a field of a bound reason, with the fields under them.
func (s scope) constantField(e ast.Expr) bool {
	root, path := fieldChain(e)
	if root == "" {
		return false
	}

	switch s[root] {
	case boundImpact:
		return path[0] == "selector"
	case boundReason:
		return true
	case unbound:
		return root == IncidentVar && (path[0] == "type" || path[0] == "status")
	}

	return false
}

// fieldChain returns the name at the root of a chain of field selections, and the fields from the root. The root is
// empty when e is not such a chain.
func fieldChain(e ast.Expr) (string, []string) {
	var path []string

	for e.Kind() == ast.SelectKind {
		path = append([]string{e.AsSelect().FieldName()}, path...)
		e = e.AsSelect().Operand()
	}

	if e.Kind() != ast.IdentKind || len(path) == 0 {
		return "", nil
	}

	return e.AsIdent(), path
}

// every reports whether ok accepts each item.
func every[T any](items []T, ok func(T) bool) bool {
	return !slices.ContainsFunc(items, func(item T) bool { return !ok(item) })
}
