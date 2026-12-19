// Package celrule evaluates the Incident and Node CEL rules of a policy, and the
// passIf expressions of the ValidationTests.
//
// An Incident rule reads "incident", which holds every field of one failure of an
// Incident under its JSON name. A Node rule reads "node", the Node as unstructured
// data. A passIf expression reads "status", the result of a test. The package
// ports the celrule package of NVSentinel, with the failure of an Incident in
// place of the HealthEvent. A rule works the same in every stage that uses it.
package celrule

// NVSentinel: commons/pkg/celrule/celrule.go

import (
	"errors"
	"fmt"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/ext"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celfields"
)

// NVSentinel: commons/pkg/celrule/celrule.go: EventVar
const (
	// IncidentVar is the CEL variable that an Incident rule reads.
	IncidentVar = "incident"
	// NodeVar is the CEL variable that a Node rule reads.
	NodeVar = "node"
	// ResultVar is the CEL variable that the passIf expression of a ValidationTest reads: the result of a test, with
	// its errorCode, its metrics and its message.
	ResultVar = "status"
)

// EvaluationError reports that the expression itself failed for the input: the input
// did not convert, the evaluation failed, or the result was not a boolean. The same
// input gives the same error again.
// NVSentinel: commons/pkg/celrule/celrule.go: EvaluationError
type EvaluationError struct {
	err error
}

// Error returns the message of the cause.
// NVSentinel: commons/pkg/celrule/celrule.go: EvaluationError.Error
func (e *EvaluationError) Error() string { return e.err.Error() }

// Unwrap returns the cause, for errors.Is and errors.As.
// NVSentinel: commons/pkg/celrule/celrule.go: EvaluationError.Unwrap
func (e *EvaluationError) Unwrap() error { return e.err }

// IsEvaluationError reports whether err is, or wraps, an EvaluationError.
// NVSentinel: commons/pkg/celrule/celrule.go: IsEvaluationError
func IsEvaluationError(err error) bool {
	var evalErr *EvaluationError

	return errors.As(err, &evalErr)
}

// IncidentRule is a compiled Incident rule.
// NVSentinel: commons/pkg/celrule/celrule.go: HealthEventRule
type IncidentRule struct {
	expression string
	program    cel.Program
}

// NodeRule is a compiled Node rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeRule
type NodeRule struct {
	expression string
	program    cel.Program
}

// NewIncidentRule compiles an Incident rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NewHealthEventRule
func NewIncidentRule(expression string) (*IncidentRule, error) {
	klog.V(4).InfoS("Creating IncidentRuleEvaluator", "expression", expression)

	program, err := compile(IncidentVar, expression)
	if err != nil {
		return nil, err
	}

	return &IncidentRule{
		expression: expression,
		program:    program,
	}, nil
}

// Evaluate evaluates the rule against entry, one failure of an Incident. The rule does not read the time of the
// failure (see IncidentEntry.LastTransitionTime).
// NVSentinel: commons/pkg/celrule/celrule.go: HealthEventRule.Evaluate
func (ir *IncidentRule) Evaluate(entry *v1alpha1.IncidentEntry) (bool, error) {
	obj, err := RoundTrip(entry)
	if err != nil {
		return false, &EvaluationError{err: fmt.Errorf("error roundtripping incident: %w", err)}
	}

	delete(obj, "lastTransitionTime")

	return evaluate(ir.program, map[string]any{
		IncidentVar: obj,
	})
}

// NewNodeRule compiles a Node rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NewNodeRule
func NewNodeRule(expression string) (*NodeRule, error) {
	klog.V(4).InfoS("Creating NodeRuleEvaluator", "expression", expression)

	program, err := compile(NodeVar, expression)
	if err != nil {
		return nil, err
	}

	return &NodeRule{
		expression: expression,
		program:    program,
	}, nil
}

// Evaluate evaluates the rule against the metadata and the spec of node.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeRule.Evaluate
func (nm *NodeRule) Evaluate(node *corev1.Node) (bool, error) {
	klog.V(5).InfoS("Evaluating NodeRuleEvaluator for node", "node", node.Name)

	nodeInfo, err := NodeToUnstructured(node)
	if err != nil {
		return false, fmt.Errorf("failed to get node metadata: %w", err)
	}

	return evaluate(nm.program, nodeInfo)
}

// ResultRule is the passIf expression of a ValidationTest.
type ResultRule struct {
	expression string
	program    cel.Program
}

// NewResultRule compiles the passIf expression of a ValidationTest. It fails when the expression cannot return a
// boolean.
func NewResultRule(expression string) (*ResultRule, error) {
	if err := CheckBooleanExpression(ResultVar, expression); err != nil {
		return nil, err
	}

	program, err := compile(ResultVar, expression)
	if err != nil {
		return nil, err
	}

	return &ResultRule{
		expression: expression,
		program:    program,
	}, nil
}

// Evaluate evaluates the expression against result, the result of a test: a map with the keys errorCode, metrics and
// message.
func (rr *ResultRule) Evaluate(result map[string]any) (bool, error) {
	return evaluate(rr.program, map[string]any{
		ResultVar: result,
	})
}

// NodeToUnstructured converts a Node to the CEL activation of a Node rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeToUnstructured
func NodeToUnstructured(node *corev1.Node) (map[string]any, error) {
	unstructuredObj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(node)
	if err != nil {
		return nil, fmt.Errorf("failed to convert node %s to unstructured: %w", node.Name, err)
	}

	restorePrunedMetadataMaps(unstructuredObj, node)

	return map[string]any{
		NodeVar: unstructuredObj,
	}, nil
}

// NodeFieldPaths returns the paths of the node that a Node rule reads. It parses
// the rule in the environment where the rule compiles. isComplete is false when
// the expression uses the node in a way that no set of paths describes.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeFieldPaths
func NodeFieldPaths(expression string) (fieldPaths [][]string, isComplete bool, err error) {
	env, err := newEnv(NodeVar)
	if err != nil {
		return nil, false, err
	}

	ast, issues := env.Parse(expression)
	if issues != nil && issues.Err() != nil {
		return nil, false, fmt.Errorf("failed to parse expression: %w", issues.Err())
	}

	fieldPaths, isComplete = celfields.FieldPaths(ast, NodeVar)

	return fieldPaths, isComplete, nil
}

// CheckBooleanExpression returns an error when expression does not compile to a
// boolean in the environment of a rule for variable: [IncidentVar], [NodeVar] or
// [ResultVar].
//
// The variable has the type cel.AnyType, so a field read such as incident.type
// has the type dyn. The type checker cannot prove that dyn is a boolean, so the
// check accepts dyn and any. The evaluator still rejects a result that is not a
// boolean when the rule runs. The check rejects a type that the type checker
// knows, such as a string or an int.
// NVSentinel: commons/pkg/celrule/celrule.go: CheckBooleanExpression
func CheckBooleanExpression(variable, expression string) error {
	_, checkedAst, err := typeCheck(variable, expression)
	if err != nil {
		return err
	}

	outputType := checkedAst.OutputType()
	if allowsBooleanResult(outputType) {
		return nil
	}

	return fmt.Errorf("expression must return a boolean, got %s", outputType)
}

// NVSentinel: commons/pkg/celrule/celrule.go: newEnv
func newEnv(variable string) (*cel.Env, error) {
	env, err := cel.NewEnv(
		cel.Variable(variable, cel.AnyType),
		ext.Strings(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create CEL environment: %w", err)
	}

	return env, nil
}

// NVSentinel: commons/pkg/celrule/celrule.go: compile
func compile(variable, expression string) (cel.Program, error) {
	env, checkedAst, err := typeCheck(variable, expression)
	if err != nil {
		return nil, err
	}

	program, err := env.Program(checkedAst)
	if err != nil {
		return nil, fmt.Errorf("failed to compile expression: %w", err)
	}

	return program, nil
}

// NVSentinel: commons/pkg/celrule/celrule.go: typeCheck
func typeCheck(variable, expression string) (*cel.Env, *cel.Ast, error) {
	env, err := newEnv(variable)
	if err != nil {
		return nil, nil, err
	}

	ast, issues := env.Parse(expression)
	if issues != nil && issues.Err() != nil {
		return nil, nil, fmt.Errorf("failed to parse expression: %w", issues.Err())
	}

	checkedAst, issues := env.Check(ast)
	if issues != nil && issues.Err() != nil {
		return nil, nil, fmt.Errorf("failed to check expression: %w", issues.Err())
	}

	return env, checkedAst, nil
}

// NVSentinel: commons/pkg/celrule/celrule.go: allowsBooleanResult
func allowsBooleanResult(outputType *cel.Type) bool {
	if outputType == nil {
		return false
	}

	return outputType.IsExactType(cel.BoolType) ||
		outputType.IsExactType(cel.DynType) ||
		outputType.IsExactType(cel.AnyType)
}

// NVSentinel: commons/pkg/celrule/celrule.go: evaluate
func evaluate(program cel.Program, activation map[string]any) (bool, error) {
	out, _, err := program.Eval(activation)
	if err != nil {
		return false, &EvaluationError{err: fmt.Errorf("failed to evaluate expression: %w", err)}
	}

	result, ok := out.Value().(bool)
	if !ok {
		return false, &EvaluationError{err: fmt.Errorf("expression did not return a boolean: %v", out)}
	}

	return result, nil
}

// restorePrunedMetadataMaps puts metadata.labels and metadata.annotations back
// as empty maps when the cache pruned them to nothing. The rules read these maps
// by key, and CEL raises "no such key: labels" for an absent map. The cache
// prunes the maps to the keys that the rules read, and the conversion drops an
// empty map (omitempty). Without the restore, a node with none of those keys
// fails every rule that guards on one.
//
// The cache keeps a nil map nil, so a map that node never had stays absent. A
// rule that asks whether the node has labels at all then gets the answer of the
// node, not of the cache.
// NVSentinel: commons/pkg/celrule/celrule.go: restorePrunedMetadataMaps
func restorePrunedMetadataMaps(unstructuredNode map[string]any, node *corev1.Node) {
	metadata, ok := unstructuredNode["metadata"].(map[string]any)
	if !ok {
		return
	}

	restore := func(field string, source map[string]string) {
		if source == nil {
			return
		}

		if _, present := metadata[field]; !present {
			metadata[field] = map[string]any{}
		}
	}

	restore("labels", node.Labels)
	restore("annotations", node.Annotations)
}
