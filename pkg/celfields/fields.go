package celfields

// NVSentinel: commons/pkg/celfields/fields.go

import (
	"slices"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/operators"
	"github.com/google/cel-go/common/types"
)

// FieldPaths returns the field paths of objectVar that compiled reads, and false when it uses the whole object.
// NVSentinel: commons/pkg/celfields/fields.go: FieldPaths
// NVSentinel: commons/pkg/celfields/fields.go: walkExpression
func FieldPaths(compiled *cel.Ast, objectVar string) (fieldPaths [][]string, isComplete bool) {
	walker := &fieldWalker{objectVar: objectVar, ok: true}
	walker.walk(compiled.NativeRep().Expr())

	if !walker.ok {
		return nil, false
	}

	return sortedUniquePaths(walker.paths), true
}

// sortedUniquePaths sorts paths, and drops the duplicates.
// NVSentinel: commons/pkg/celfields/fields.go: sortedUniquePaths
func sortedUniquePaths(paths [][]string) [][]string {
	slices.SortFunc(paths, slices.Compare)

	return slices.CompactFunc(paths, slices.Equal)
}

// fieldWalker collects the field paths that an expression reads from the object variable.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker
type fieldWalker struct {
	// objectVar is the name of the object variable.
	objectVar string
	// paths holds the field paths that the expression reads from the object variable.
	paths [][]string
	// shadowed counts the comprehension bindings in scope that have the name of the object variable.
	shadowed int
	// ok is false when the expression uses the whole object, and then the walk stops.
	ok bool
}

// walk records expr as a membership test or as a chain, or else walks the children of expr.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walk
func (w *fieldWalker) walk(expr ast.Expr) {
	if expr == nil || !w.ok {
		return
	}

	if w.recordMembership(expr) {
		return
	}

	if w.recordChain(expr) {
		return
	}

	w.walkChildren(expr)
}

// recordChain reports whether expr is a chain of field accesses from a root that a cache can hold, and records it.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.recordChain
func (w *fieldWalker) recordChain(expr ast.Expr) bool {
	base, path, _ := w.resolveChain(expr)

	return w.record(base, path, expr)
}

// recordMembership records `"key" in <chain>` as a read of that one key, and reports whether expr is such a test.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.recordMembership
func (w *fieldWalker) recordMembership(expr ast.Expr) bool {
	if expr.Kind() != ast.CallKind {
		return false
	}

	call := expr.AsCall()
	if !isInCall(call) {
		return false
	}

	key, isLiteralKey := stringLiteral(call.Args()[0])
	if !isLiteralKey {
		return false
	}

	container := call.Args()[1]

	base, path, exact := w.resolveChain(container)
	if exact {
		path = append(path, key)
	}

	return w.record(base, path, container)
}

// record adds path to the reads of base, the root of chain, and reports whether a cache can hold base.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.record
func (w *fieldWalker) record(base ast.Expr, path []string, chain ast.Expr) bool {
	switch {
	case base == nil:
		return false

	case w.isObjectVar(base):
		if len(path) == 0 {
			w.ok = false

			return true
		}

		w.paths = append(w.paths, slices.Clone(path))
		w.walkIndexKeys(chain)

		return true

	default:
		return false
	}
}

// isObjectVar reports whether base is the object variable, and not a comprehension binding that shadows its name.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.isObjectVar
func (w *fieldWalker) isObjectVar(base ast.Expr) bool {
	return base.Kind() == ast.IdentKind && base.AsIdent() == w.objectVar && w.shadowed == 0
}

// walkChildren walks the children of expr.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkChildren
func (w *fieldWalker) walkChildren(expr ast.Expr) {
	switch expr.Kind() {
	case ast.SelectKind:
		w.walk(expr.AsSelect().Operand())
	case ast.CallKind:
		w.walkCall(expr.AsCall())
	case ast.ListKind:
		for _, element := range expr.AsList().Elements() {
			w.walk(element)
		}
	case ast.MapKind:
		w.walkMapEntries(expr.AsMap().Entries())
	case ast.StructKind:
		w.walkStructFields(expr.AsStruct().Fields())
	case ast.ComprehensionKind:
		w.walkComprehension(expr.AsComprehension())
	case ast.IdentKind, ast.LiteralKind, ast.UnspecifiedExprKind:
	}
}

// walkCall walks the target and the arguments of call.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkCall
func (w *fieldWalker) walkCall(call ast.CallExpr) {
	if call.IsMemberFunction() {
		w.walk(call.Target())
	}

	for _, arg := range call.Args() {
		w.walk(arg)
	}
}

// walkMapEntries walks the keys and the values of entries.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkMapEntries
func (w *fieldWalker) walkMapEntries(entries []ast.EntryExpr) {
	for _, entry := range entries {
		mapEntry := entry.AsMapEntry()
		w.walk(mapEntry.Key())
		w.walk(mapEntry.Value())
	}
}

// walkStructFields walks the values of fields.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkStructFields
func (w *fieldWalker) walkStructFields(fields []ast.EntryExpr) {
	for _, field := range fields {
		w.walk(field.AsStructField().Value())
	}
}

// walkComprehension walks comprehension: its bindings are in scope for the loop, only the accumulator for the result.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkComprehension
func (w *fieldWalker) walkComprehension(comprehension ast.ComprehensionExpr) {
	w.walk(comprehension.IterRange())
	w.walk(comprehension.AccuInit())

	w.pushBinding(comprehension.AccuVar())
	w.pushBinding(comprehension.IterVar())

	if comprehension.HasIterVar2() {
		w.pushBinding(comprehension.IterVar2())
	}

	w.walk(comprehension.LoopCondition())
	w.walk(comprehension.LoopStep())

	if comprehension.HasIterVar2() {
		w.popBinding(comprehension.IterVar2())
	}

	w.popBinding(comprehension.IterVar())

	w.walk(comprehension.Result())

	w.popBinding(comprehension.AccuVar())
}

// walkIndexKeys walks the computed keys of the index operations of the chain expr, because they read the object too.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkIndexKeys
func (w *fieldWalker) walkIndexKeys(expr ast.Expr) {
	for w.ok {
		switch expr.Kind() {
		case ast.SelectKind:
			expr = expr.AsSelect().Operand()
		case ast.CallKind:
			call := expr.AsCall()
			if !isIndexCall(call) {
				return
			}

			w.walk(call.Args()[1])

			expr = call.Args()[0]
		case ast.ComprehensionKind, ast.IdentKind, ast.ListKind,
			ast.LiteralKind, ast.MapKind, ast.StructKind, ast.UnspecifiedExprKind:
			return
		}
	}
}

// resolveChain returns the root of the chain expr or nil, the path from the root, and false for a computed index.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.resolveChain
func (w *fieldWalker) resolveChain(expr ast.Expr) (base ast.Expr, path []string, exact bool) {
	switch expr.Kind() {
	case ast.IdentKind:
		return expr, nil, true
	case ast.SelectKind:
		return w.resolveSelectChain(expr.AsSelect())
	case ast.CallKind:
		if call := expr.AsCall(); isIndexCall(call) {
			return w.resolveIndexChain(call)
		}

		return expr, nil, true
	case ast.ComprehensionKind, ast.ListKind, ast.LiteralKind,
		ast.MapKind, ast.StructKind, ast.UnspecifiedExprKind:
		return nil, nil, false
	}

	return nil, nil, false
}

// resolveSelectChain resolves the chain of a field selection.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.resolveSelectChain
func (w *fieldWalker) resolveSelectChain(selectExpr ast.SelectExpr) (base ast.Expr, path []string, exact bool) {
	base, path, exact = w.resolveChain(selectExpr.Operand())
	if base == nil || !exact {
		return base, path, exact
	}

	return base, append(path, selectExpr.FieldName()), true
}

// resolveIndexChain resolves the chain of an index operation, which a computed key cuts short.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.resolveIndexChain
func (w *fieldWalker) resolveIndexChain(call ast.CallExpr) (base ast.Expr, path []string, exact bool) {
	base, path, exact = w.resolveChain(call.Args()[0])
	if base == nil || !exact {
		return base, path, exact
	}

	if key, ok := stringLiteral(call.Args()[1]); ok {
		return base, append(path, key), true
	}

	return base, path, false
}

// pushBinding enters a comprehension binding, which shadows the object variable when it has its name.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.pushBinding
func (w *fieldWalker) pushBinding(name string) {
	if name == w.objectVar {
		w.shadowed++
	}
}

// popBinding leaves a binding that pushBinding entered.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.popBinding
func (w *fieldWalker) popBinding(name string) {
	if name == w.objectVar {
		w.shadowed--
	}
}

// isIndexCall reports whether call is the index operation `<container>[<key>]`.
// NVSentinel: commons/pkg/celfields/fields.go: isIndexCall
func isIndexCall(call ast.CallExpr) bool {
	return call.FunctionName() == operators.Index && !call.IsMemberFunction() && len(call.Args()) == 2
}

// isInCall reports whether call is the membership test `<key> in <container>`, also from an older parser.
// NVSentinel: commons/pkg/celfields/fields.go: isInCall
func isInCall(call ast.CallExpr) bool {
	name := call.FunctionName()
	if name != operators.In && name != operators.OldIn {
		return false
	}

	return !call.IsMemberFunction() && len(call.Args()) == 2
}

// stringLiteral returns the value of expr when expr is a string literal.
// NVSentinel: commons/pkg/celfields/fields.go: stringLiteral
func stringLiteral(expr ast.Expr) (string, bool) {
	if expr.Kind() != ast.LiteralKind {
		return "", false
	}

	value, ok := expr.AsLiteral().(types.String)
	if !ok {
		return "", false
	}

	return string(value), true
}
