// Package celfields finds the field paths that a compiled CEL expression reads
// from a named object variable. A caller uses the paths to prune an informer
// cache to the fields that its expressions read. It ports the celfields package
// of NVSentinel.
//
// The caller names the object variable, because each component binds its own:
// kubernetes-object-monitor binds resource, and fault-quarantine binds node.
package celfields

// NVSentinel: commons/pkg/celfields/fields.go

import (
	"slices"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/operators"
	"cel.dev/cel-go/common/types"
)

// FieldPaths returns the field paths of objectVar that compiled reads, each as
// a slice of segments. With objectVar "resource",
// `resource.status.conditions.exists(c, c.type == "Ready")` gives
// [["status", "conditions"]]. A map key can contain dots, so
// metadata.labels["nvidia.com/gpu.present"] is three segments, not five.
//
// A path stands for the whole subtree under it. So it covers every element of
// a comprehension, and every key of a computed index such as
// metadata.labels[resource.spec.nodeName].
//
// isComplete is false when the expression uses the object as a whole, as in
// size(resource). The caller must then cache the whole object, because a
// cache with only some of the fields that the expression reads changes the
// results.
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
// lookupFunc is empty when the environment of the caller has no lookup
// function. Then no call roots a chain that the cache can serve.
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

// fieldWalker collects the field paths that an expression reads from the
// object variable, and from the objects that lookup() returns. shadowed counts
// the comprehension bindings in scope that have the name of the object
// variable. So the walker does not read such a binding as the object.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker
type fieldWalker struct {
	objectVar        string
	lookupFunc       string
	paths            [][]string
	lookupFieldPaths []lookupFieldPath
	shadowed         int
	ok               bool
}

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

// recordChain records e when it is a chain of field accesses with a root that
// the cache can hold. That root is the object variable, or a lookup() call that
// names its apiVersion and kind with string literals. It reports whether e was
// such a chain.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.recordChain
func (w *fieldWalker) recordChain(e ast.Expr) bool {
	base, path, _ := w.resolveChain(e)

	return w.record(base, path, e)
}

// recordMembership records `"key" in <chain>` as a read of that one key, not of
// the whole container. It reports whether e was such a test.
//
// A map pruned to the key k answers `'k' in m` as the full map does, and the
// cache prunes only maps. An absent key raises `no such key`, so a rule reads
// an optional label behind an `in` guard. Without this case, each guard keeps
// the whole map in the cache.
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
		// A computed key can name any entry, so the expression reads the whole
		// container. On false, the walk records the container as a chain.
		return false
	}

	container := call.Args()[1]

	base, path, exact := w.resolveChain(container)
	if exact {
		path = append(path, key)
	}

	return w.record(base, path, container)
}

// record adds path to the reads of base, the root of the chain. chain is the
// expression of the path: its computed index keys are reads too. It reports
// whether base is an object that the cache can hold.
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
		// The arguments name the object, and can read the object variable or
		// call lookup() again.
		w.walkCall(base.AsCall())

		return true

	default:
		return false
	}
}

// isObjectVar reports whether base is the object variable, and not a
// comprehension binding that shadows its name.
// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.isObjectVar
func (w *fieldWalker) isObjectVar(base ast.Expr) bool {
	return base.Kind() == ast.IdentKind && base.AsIdent() == w.objectVar && w.shadowed == 0
}

// recordLookup records one field path of the object that call returns. It
// skips a call with a computed apiVersion or kind. The GVK of such a call is
// not known before the expression runs, so the call reads the API, not the
// cache.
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

// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkCall
func (w *fieldWalker) walkCall(call ast.CallExpr) {
	if call.IsMemberFunction() {
		w.walk(call.Target())
	}

	for _, arg := range call.Args() {
		w.walk(arg)
	}
}

// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkMapEntries
func (w *fieldWalker) walkMapEntries(entries []ast.EntryExpr) {
	for _, entry := range entries {
		mapEntry := entry.AsMapEntry()
		w.walk(mapEntry.Key())
		w.walk(mapEntry.Value())
	}
}

// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.walkStructFields
func (w *fieldWalker) walkStructFields(fields []ast.EntryExpr) {
	for _, field := range fields {
		w.walk(field.AsStructField().Value())
	}
}

// walkComprehension walks a comprehension with the scopes of its bindings. The
// iteration range and the start value of the accumulator are in the outer
// scope. The loop body sees the iteration and accumulator variables, and the
// result sees only the accumulator.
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

// walkIndexKeys walks the key expressions of the index operations in a
// recorded chain. The chain covers the values, but a computed key such as
// metadata.labels[resource.spec.nodeName] also reads the object.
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

// resolveChain reads e as a chain of field accesses. It returns the root of the
// chain, and the field path that the chain reads from the root. base is nil
// when e is not a chain. exact is false when a computed index cuts the path
// short. The cache then keeps the whole subtree at path, so the reads under it
// need no longer path.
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

		// Any other call ends the chain. The caller decides whether the call is
		// a lookup() that the cache can serve.
		return e, nil, true
	case ast.ComprehensionKind, ast.ListKind, ast.LiteralKind,
		ast.MapKind, ast.StructKind, ast.UnspecifiedExprKind:
		return nil, nil, false
	}

	return nil, nil, false
}

// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.resolveSelectChain
func (w *fieldWalker) resolveSelectChain(selectExpr ast.SelectExpr) (base ast.Expr, path []string, exact bool) {
	base, path, exact = w.resolveChain(selectExpr.Operand())
	if base == nil || !exact {
		return base, path, exact
	}

	return base, append(path, selectExpr.FieldName()), true
}

// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.resolveIndexChain
func (w *fieldWalker) resolveIndexChain(call ast.CallExpr) (base ast.Expr, path []string, exact bool) {
	base, path, exact = w.resolveChain(call.Args()[0])
	if base == nil || !exact {
		return base, path, exact
	}

	if key, ok := stringLiteral(call.Args()[1]); ok {
		return base, append(path, key), true
	}

	// A computed key can select any entry, so the cache keeps the whole subtree.
	return base, path, false
}

// pushBinding enters a comprehension binding. A binding with the name of the
// object variable shadows the variable while the binding is in scope.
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

// NVSentinel: commons/pkg/celfields/fields.go: isIndexCall
func isIndexCall(call ast.CallExpr) bool {
	return call.FunctionName() == operators.Index && !call.IsMemberFunction() && len(call.Args()) == 2
}

// isInCall reports whether call is the membership test `<key> in <container>`.
// The parser gives operators.In. isInCall also accepts operators.OldIn, for an
// AST from an older parser.
// NVSentinel: commons/pkg/celfields/fields.go: isInCall
func isInCall(call ast.CallExpr) bool {
	name := call.FunctionName()
	if name != operators.In && name != operators.OldIn {
		return false
	}

	return !call.IsMemberFunction() && len(call.Args()) == 2
}

// NVSentinel: commons/pkg/celfields/fields.go: fieldWalker.isLookupCall
func (w *fieldWalker) isLookupCall(e ast.Expr) bool {
	if w.lookupFunc == "" || e.Kind() != ast.CallKind {
		return false
	}

	call := e.AsCall()

	return call.FunctionName() == w.lookupFunc && !call.IsMemberFunction() && len(call.Args()) == lookupArgs
}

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
