package celrule

import (
	"fmt"
	"slices"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/operators"
	"github.com/google/cel-go/common/types"
	"k8s.io/klog/v2"
)

// ResourceSliceWatch is what expressions read of the ResourceSlices: whether they read them, and of which drivers.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: resourceSliceWatch
type ResourceSliceWatch struct {
	// Enabled is true when an expression reads the variable resourceSlices.
	Enabled bool
	// Drivers are the drivers of the only ResourceSlices that the expressions read, sorted, or nil for every driver.
	Drivers []string
}

// WatchResourceSlices returns what the expressions, with CriteriaOptions, read of the ResourceSlices.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: buildReadinessPrograms
func WatchResourceSlices(expressions []string) (ResourceSliceWatch, error) {
	var watch ResourceSliceWatch

	admitAllDrivers := false

	for _, expression := range expressions {
		_, checkedAST, err := typeCheck(NodeVar, expression, CriteriaOptions()...)
		if err != nil {
			return ResourceSliceWatch{}, fmt.Errorf("failed to check %q: %w", expression, err)
		}

		if !referencesVariable(checkedAST, ResourceSlicesVar) {
			continue
		}

		watch.Enabled = true

		drivers, derived := resourceSliceDriverLiterals(checkedAST)
		if !derived {
			admitAllDrivers = true

			klog.InfoS("The ResourceSlices of every driver wake the controllers and stay whole in the cache: an "+
				"expression reads resourceSlices outside a comprehension that tests the driver",
				"expression", expression)

			continue
		}

		watch.Drivers = append(watch.Drivers, drivers...)
	}

	if admitAllDrivers {
		watch.Drivers = nil
	} else if watch.Enabled {
		slices.Sort(watch.Drivers)
		watch.Drivers = slices.Compact(watch.Drivers)
	}

	return watch, nil
}

// referencesVariable reports whether the checked expression resolves an identifier to the variable name.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: referencesVariable
func referencesVariable(checkedAST *cel.Ast, name string) bool {
	for _, ref := range checkedAST.NativeRep().ReferenceMap() {
		if ref.Name == name {
			return true
		}
	}

	return false
}

// resourceSliceDriverLiterals returns the drivers that limit each read of resourceSlices.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: resourceSliceDriverLiterals
func resourceSliceDriverLiterals(checkedAST *cel.Ast) (drivers []string, derived bool) {
	references := checkedAST.NativeRep().ReferenceMap()

	reads := ast.MatchDescendants(ast.NavigateAST(checkedAST.NativeRep()), func(expr ast.NavigableExpr) bool {
		reference, found := references[expr.ID()]

		return expr.Kind() == ast.IdentKind && found && reference.Name == ResourceSlicesVar
	})
	if len(reads) == 0 {
		return nil, false
	}

	for _, read := range reads {
		literals, ok := comprehensionDrivers(read)
		if !ok {
			return nil, false
		}

		drivers = append(drivers, literals...)
	}

	return drivers, true
}

// comprehensionDrivers returns the drivers of the driver tests at the top of the predicate of a comprehension on read.
func comprehensionDrivers(read ast.NavigableExpr) ([]string, bool) {
	parent, ok := read.Parent()
	if !ok || parent.Kind() != ast.ComprehensionKind {
		return nil, false
	}

	comprehension := parent.AsComprehension()
	if comprehension.IterRange().ID() != read.ID() || comprehension.HasIterVar2() {
		return nil, false
	}

	predicate, ok := comprehensionPredicate(comprehension)
	if !ok {
		return nil, false
	}

	var drivers []string
	for _, term := range conjuncts(predicate) {
		drivers = append(drivers, driverTestLiterals(term, comprehension.IterVar())...)
	}

	return drivers, len(drivers) > 0
}

// comprehensionPredicate returns the predicate of an exists, exists_one, filter or map with a filter, from its step.
func comprehensionPredicate(comprehension ast.ComprehensionExpr) (ast.Expr, bool) {
	step := comprehension.LoopStep()
	if step.Kind() != ast.CallKind {
		return nil, false
	}

	call := step.AsCall()
	args := call.Args()
	accumulator := comprehension.AccuVar()

	isOrStep := call.FunctionName() == operators.LogicalOr && len(args) == 2 && isIdent(args[0], accumulator)
	isConditionalStep := call.FunctionName() == operators.Conditional && len(args) == 3 && isIdent(args[2], accumulator)

	switch {
	case isOrStep:
		return args[1], true
	case isConditionalStep:
		return args[0], true
	default:
		return nil, false
	}
}

// conjuncts returns the terms of expr at the top level of its conjunction, or expr alone.
func conjuncts(expr ast.Expr) []ast.Expr {
	isConjunction := expr.Kind() == ast.CallKind && expr.AsCall().FunctionName() == operators.LogicalAnd
	if !isConjunction {
		return []ast.Expr{expr}
	}

	var terms []ast.Expr
	for _, arg := range expr.AsCall().Args() {
		terms = append(terms, conjuncts(arg)...)
	}

	return terms
}

// driverTestLiterals returns the literals of an == or in on the driver of iterVar.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: driverTestLiterals
func driverTestLiterals(term ast.Expr, iterVar string) []string {
	if term.Kind() != ast.CallKind {
		return nil
	}

	call := term.AsCall()
	if call.IsMemberFunction() || len(call.Args()) != 2 {
		return nil
	}

	switch call.FunctionName() {
	case operators.Equals:
		return equalityLiteral(call, iterVar)
	case operators.In, operators.OldIn:
		return membershipLiterals(call, iterVar)
	default:
		return nil
	}
}

// equalityLiteral returns the string literal that the == call compares the driver of iterVar with.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: equalityLiteral
func equalityLiteral(call ast.CallExpr, iterVar string) []string {
	left, right := call.Args()[0], call.Args()[1]
	if isDriverSelect(right, iterVar) {
		left, right = right, left
	}

	literal, ok := stringLiteral(right)
	if !isDriverSelect(left, iterVar) || !ok {
		return nil
	}

	return []string{literal}
}

// membershipLiterals returns the list literals of an in call whose left operand is the driver of iterVar.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: membershipLiterals
func membershipLiterals(call ast.CallExpr, iterVar string) []string {
	left, right := call.Args()[0], call.Args()[1]
	if !isDriverSelect(left, iterVar) || right.Kind() != ast.ListKind {
		return nil
	}

	literals, ok := stringLiterals(right.AsList().Elements())
	if !ok {
		return nil
	}

	return literals
}

// isDriverSelect reports whether expr is the field access iterVar.spec.driver, and no presence test.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: isDriverSelect
func isDriverSelect(expr ast.Expr, iterVar string) bool {
	if !isFieldSelect(expr, "driver") {
		return false
	}

	spec := expr.AsSelect().Operand()
	if !isFieldSelect(spec, "spec") {
		return false
	}

	return isIdent(spec.AsSelect().Operand(), iterVar)
}

// isFieldSelect reports whether expr is a selection of the field, and no presence test.
func isFieldSelect(expr ast.Expr, field string) bool {
	if expr.Kind() != ast.SelectKind {
		return false
	}

	selection := expr.AsSelect()

	return !selection.IsTestOnly() && selection.FieldName() == field
}

// isIdent reports whether expr is the identifier name.
func isIdent(expr ast.Expr, name string) bool {
	return expr.Kind() == ast.IdentKind && expr.AsIdent() == name
}

// stringLiteral returns the value of expr when expr is a string literal.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: stringLiteral
func stringLiteral(expr ast.Expr) (string, bool) {
	if expr.Kind() != ast.LiteralKind {
		return "", false
	}

	value, ok := expr.AsLiteral().(types.String)

	return string(value), ok
}

// stringLiterals returns the values of elements when each element is a string literal.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: stringLiterals
func stringLiterals(elements []ast.Expr) ([]string, bool) {
	values := make([]string, 0, len(elements))

	for _, element := range elements {
		value, ok := stringLiteral(element)
		if !ok {
			return nil, false
		}

		values = append(values, value)
	}

	return values, true
}
