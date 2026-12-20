package celfields

// NVSentinel: commons/pkg/celfields/fields.go

import (
	"slices"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/operators"
	"cel.dev/cel-go/common/types"
)

// FieldPaths returns the field paths of objectVar that compiled reads, and false when it uses the whole object.
// NVSentinel: commons/pkg/celfields/fields.go: FieldPaths
func FieldPaths(compiled *cel.Ast, objectVar string) (fieldPaths [][]string, isComplete bool) {
	if compiled == nil || compiled.NativeRep() == nil {
		return nil, false
	}

	w := walkExpression(compiled, objectVar, "")
	if !w.ok {
		return nil, false
	}

	return sortedUniquePaths(w.paths), true
}

// walkExpression walks compiled, and returns the walker with what it read.
// NVSentinel: commons/pkg/celfields/fields.go: walkExpression
func walkExpression(compiled *cel.Ast, objectVar, lookupFunc string) *fieldWalker {
	w := &fieldWalker{objectVar: objectVar, lookupFunc: lookupFunc, ok: true}
	w.walk(compiled.NativeRep().Expr())

	return w
}

// sortedUniquePaths sorts paths, and drops the duplicates.
// NVSentinel: commons/pkg/celfields/fields.go: sortedUniquePaths
func sortedUniquePaths(paths [][]string) [][]string {
	slices.SortFunc(paths, slices.Compare)

	return slices.CompactFunc(paths, slices.Equal)
}

// fieldWalker collects the field paths that an expression reads from the object variable and from lookup() results.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker
type fieldWalker struct {
	// objectVar is the name of the object variable.
	objectVar string
	// lookupFunc is the name of the lookup function, or empty for none.
	lookupFunc string
	// paths holds the field paths that the expression reads from the object variable.
	paths [][]string
	// lookupFieldPaths holds the field paths that the expression reads from the objects of lookup() calls.
	lookupFieldPaths []lookupFieldPath
	// shadowed counts the comprehension bindings in scope that have the name of the object variable.
	shadowed int
	// ok is false when the expression uses the whole object, and then the walk stops.
	ok bool
}

// walk records e as a membership test or as a chain, or else walks the children of e.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walk
func (w *fieldWalker) walk(e ast.Expr) {
	if e == nil || !w.ok {
		return
	}

	if w.recordMembership(e) {
		return
	}

	if w.recordChain(e) {
		return
	}

	w.walkChildren(e)
}

// recordChain reports whether e is a chain of field accesses from a root that a cache can hold, and records it.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.recordChain
func (w *fieldWalker) recordChain(e ast.Expr) bool {
	base, path, _ := w.resolveChain(e)

	return w.record(base, path, e)
}

// recordMembership records `"key" in <chain>` as a read of that one key, and reports whether e was such a test.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.recordMembership
func (w *fieldWalker) recordMembership(e ast.Expr) bool {
	if e.Kind() != ast.CallKind {
		return false
	}

	call := e.AsCall()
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

	case w.isLookupCall(base):
		w.recordLookup(base.AsCall(), path)
		w.walkIndexKeys(chain)
		w.walkCall(base.AsCall())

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

// recordLookup records one field path of the object of call, when call names its apiVersion and kind with literals.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.recordLookup
func (w *fieldWalker) recordLookup(call ast.CallExpr, path []string) {
	apiVersion, versionOK := stringLiteral(call.Args()[0])
	kind, kindOK := stringLiteral(call.Args()[1])

	if !versionOK || !kindOK {
		return
	}

	w.lookupFieldPaths = append(w.lookupFieldPaths, lookupFieldPath{
		apiVersion: apiVersion,
		kind:       kind,
		path:       slices.Clone(path),
	})
}

// walkChildren walks the children of e.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkChildren
func (w *fieldWalker) walkChildren(e ast.Expr) {
	switch e.Kind() {
	case ast.SelectKind:
		w.walk(e.AsSelect().Operand())
	case ast.CallKind:
		w.walkCall(e.AsCall())
	case ast.ListKind:
		for _, element := range e.AsList().Elements() {
			w.walk(element)
		}
	case ast.MapKind:
		w.walkMapEntries(e.AsMap().Entries())
	case ast.StructKind:
		w.walkStructFields(e.AsStruct().Fields())
	case ast.ComprehensionKind:
		w.walkComprehension(e.AsComprehension())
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

// walkComprehension walks c with its bindings in scope for the loop, and only the accumulator in scope for the result.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkComprehension
func (w *fieldWalker) walkComprehension(c ast.ComprehensionExpr) {
	w.walk(c.IterRange())
	w.walk(c.AccuInit())

	w.pushBinding(c.AccuVar())
	w.pushBinding(c.IterVar())

	if c.HasIterVar2() {
		w.pushBinding(c.IterVar2())
	}

	w.walk(c.LoopCondition())
	w.walk(c.LoopStep())

	if c.HasIterVar2() {
		w.popBinding(c.IterVar2())
	}

	w.popBinding(c.IterVar())

	w.walk(c.Result())

	w.popBinding(c.AccuVar())
}

// walkIndexKeys walks the computed keys of the index operations of the chain e, because they read the object too.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkIndexKeys
func (w *fieldWalker) walkIndexKeys(e ast.Expr) {
	for w.ok {
		switch e.Kind() {
		case ast.SelectKind:
			e = e.AsSelect().Operand()
		case ast.CallKind:
			call := e.AsCall()
			if !isIndexCall(call) {
				return
			}

			w.walk(call.Args()[1])

			e = call.Args()[0]
		case ast.ComprehensionKind, ast.IdentKind, ast.ListKind,
			ast.LiteralKind, ast.MapKind, ast.StructKind, ast.UnspecifiedExprKind:
			return
		}
	}
}

// resolveChain returns the root of the chain e or nil, the path from the root, and false for a computed index.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.resolveChain
func (w *fieldWalker) resolveChain(e ast.Expr) (base ast.Expr, path []string, exact bool) {
	switch e.Kind() {
	case ast.IdentKind:
		return e, nil, true
	case ast.SelectKind:
		return w.resolveSelectChain(e.AsSelect())
	case ast.CallKind:
		if call := e.AsCall(); isIndexCall(call) {
			return w.resolveIndexChain(call)
		}

		return e, nil, true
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

// isLookupCall reports whether e is a call of the lookup function with all its arguments.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.isLookupCall
func (w *fieldWalker) isLookupCall(e ast.Expr) bool {
	if w.lookupFunc == "" || e.Kind() != ast.CallKind {
		return false
	}

	call := e.AsCall()

	return call.FunctionName() == w.lookupFunc && !call.IsMemberFunction() && len(call.Args()) == lookupArgs
}

// stringLiteral returns the value of e when e is a string literal.
// NVSentinel: commons/pkg/celfields/fields.go: stringLiteral
func stringLiteral(e ast.Expr) (string, bool) {
	if e.Kind() != ast.LiteralKind {
		return "", false
	}

	value, ok := e.AsLiteral().(types.String)
	if !ok {
		return "", false
	}

	return string(value), true
}
