// Package celrule evaluates the Incident and Node CEL rules of a policy, and the
// passIf expressions of the ValidationTests.
//
// An Incident rule reads "incident", which holds every field of one failure of an
// Incident under its JSON name. A Node rule reads "node", the Node as unstructured
// data. A passIf expression reads "status", the result of a test. It is the celrule
// package of NVSentinel, with the failure of an Incident in place of the
// HealthEvent, so a rule works the same in every stage that evaluates it.
package celrule

import (
	"errors"
	"fmt"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/ext"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celfields"
)

const (
	// IncidentVar is the CEL variable the Incident rules are evaluated against.
	IncidentVar = "incident"
	// NodeVar is the CEL variable the Node rules are evaluated against.
	NodeVar = "node"
	// ResultVar is the CEL variable the passIf expressions of the ValidationTests are evaluated against: the
	// result of a test, with its errorCode, its metrics and its message.
	ResultVar = "status"
)

// EvaluationError reports that the expression itself failed for the input: the input
// did not convert, evaluation failed, or the result was not a boolean. Evaluating the
// same input again gives the same error.
type EvaluationError struct {
	err error
}

func (e *EvaluationError) Error() string { return e.err.Error() }
func (e *EvaluationError) Unwrap() error { return e.err }

// IsEvaluationError reports whether err is, or wraps, an EvaluationError.
func IsEvaluationError(err error) bool {
	var evalErr *EvaluationError

	return errors.As(err, &evalErr)
}

type IncidentRule struct {
	expression string
	program    cel.Program
}

type NodeRule struct {
	expression string
	program    cel.Program
}

// NewIncidentRule compiles an Incident rule.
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

// Evaluate evaluates the CEL expression against the provided failure of an Incident.
func (ir *IncidentRule) Evaluate(entry *v1alpha1.IncidentEntry) (bool, error) {
	obj, err := RoundTrip(entry)
	if err != nil {
		return false, &EvaluationError{err: fmt.Errorf("error roundtripping incident: %w", err)}
	}

	return evaluate(ir.program, map[string]any{
		IncidentVar: obj,
	})
}

// NewNodeRule compiles a Node rule.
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

// Evaluate evaluates the CEL expression against the metadata and spec of node.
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

// Evaluate evaluates the CEL expression against the result of a test: a map with the keys errorCode, metrics and
// message.
func (rr *ResultRule) Evaluate(result map[string]any) (bool, error) {
	return evaluate(rr.program, map[string]any{
		ResultVar: result,
	})
}

// NodeToUnstructured converts a Node to the CEL activation of a Node rule.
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

// NodeFieldPaths returns the paths of the node a Node rule reads, parsed in the
// environment the rule compiles in. isComplete is false when the expression uses
// the node in a way no set of paths describes.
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

// CheckBooleanExpression reports whether expression compiles to a boolean in the
// same environment as a rule for variable.
//
// variable is "incident" or "node". A field read such as incident.type has
// type dyn, because the variable is cel.AnyType, so the type checker cannot
// prove it is a boolean. Dyn and any are accepted here. The evaluator still
// rejects a non-boolean result when the rule runs. A type the checker knows,
// such as a string or an int, is rejected here.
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

func allowsBooleanResult(outputType *cel.Type) bool {
	if outputType == nil {
		return false
	}

	return outputType.IsExactType(cel.BoolType) ||
		outputType.IsExactType(cel.DynType) ||
		outputType.IsExactType(cel.AnyType)
}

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
// as empty maps when pruning is what emptied them.
//
// The rules read these maps by key, and CEL raises "no such key: labels" for an
// absent map rather than evaluating the guard as false. Both fields carry
// omitempty, so the conversion drops whichever one is empty, and the informer
// cache prunes them to the keys the rules read: a node holding none of those
// keys converts with no maps at all, which fails every rule that guards on one.
//
// node is the source the conversion ran over, and it still tells the two cases
// apart because pruning keeps a nil map nil. A map the node never had stays
// absent, so a rule asking whether the node carries any labels at all reads the
// node rather than the cache.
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
