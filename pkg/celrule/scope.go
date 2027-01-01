package celrule

import (
	"maps"
	"slices"

	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/operators"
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

	return root == IncidentVar && s[root] == unbound && slices.Equal(path, []string{impactKey})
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
		return slices.Contains([]string{entityKey, reasonKey, agentKey}, path[0])
	case unbound:
		return root == IncidentVar && (path[0] == typeKey || path[0] == selectorKey)
	}

	return false
}
