package celrule

// NVSentinel: commons/pkg/celrule/celrule.go

import (
	"fmt"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/ext"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celfields"
)

// The CEL variables of the rules.
// NVSentinel: commons/pkg/celrule/celrule.go: EventVar
const (
	// IncidentVar is the CEL variable that an Incident rule reads.
	IncidentVar = "incident"
	// NodeVar is the CEL variable that a Node rule reads.
	NodeVar = "node"
	// PodVar is the CEL variable that a Pod rule reads.
	PodVar = "pod"
	// ResultVar is the CEL variable that the passIf expression of a ValidationTest reads: the result of a test.
	ResultVar = "status"
)

// IncidentRule is a compiled Incident rule.
// NVSentinel: commons/pkg/celrule/celrule.go: HealthEventRule
type IncidentRule struct {
	// expression is the source of the rule.
	expression string
	// program is the compiled rule.
	program cel.Program
}

// NodeRule is a compiled Node rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeRule
type NodeRule struct {
	// program is the compiled rule.
	program cel.Program
}

// NewIncidentRule compiles an Incident rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NewHealthEventRule
func NewIncidentRule(expression string) (*IncidentRule, error) {
	klog.V(4).InfoS("Compile an Incident rule", "expression", expression)

	program, err := compile(IncidentVar, expression)
	if err != nil {
		return nil, fmt.Errorf("failed to create the Incident rule: %w", err)
	}

	return &IncidentRule{
		expression: expression,
		program:    program,
	}, nil
}

// Evaluate evaluates the rule against entry, one failure of an Incident, as the rule view of the failure.
// NVSentinel: commons/pkg/celrule/celrule.go: HealthEventRule.Evaluate
func (ir *IncidentRule) Evaluate(entry *v1alpha1.IncidentEntry) (bool, error) {
	matched, err := evaluate(ir.program, map[string]any{IncidentVar: failureView(entry)})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the Incident rule: %w", err)
	}

	return matched, nil
}

// NewNodeRule compiles a Node rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NewNodeRule
func NewNodeRule(expression string) (*NodeRule, error) {
	klog.V(4).InfoS("Compile a Node rule", "expression", expression)

	program, err := compile(NodeVar, expression)
	if err != nil {
		return nil, fmt.Errorf("failed to create the Node rule: %w", err)
	}

	return &NodeRule{program: program}, nil
}

// Evaluate evaluates the rule against the metadata and the spec of node.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeRule.Evaluate
func (nm *NodeRule) Evaluate(node *corev1.Node) (bool, error) {
	klog.V(5).InfoS("Evaluate a Node rule", "node", node.Name)

	nodeInfo, err := nodeToUnstructured(node)
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the Node rule: %w", err)
	}

	matched, err := evaluate(nm.program, nodeInfo)
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the Node rule: %w", err)
	}

	return matched, nil
}

// PodRule is a compiled Pod rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeRule
type PodRule struct {
	// program is the compiled rule.
	program cel.Program
}

// NewPodRule compiles a Pod rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NewNodeRule
func NewPodRule(expression string) (*PodRule, error) {
	klog.V(4).InfoS("Compile a Pod rule", "expression", expression)

	program, err := compile(PodVar, expression)
	if err != nil {
		return nil, fmt.Errorf("failed to create the Pod rule: %w", err)
	}

	return &PodRule{program: program}, nil
}

// Evaluate evaluates the rule against the metadata and the spec of pod.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeRule.Evaluate
func (pr *PodRule) Evaluate(pod *corev1.Pod) (bool, error) {
	podInfo, err := runtime.DefaultUnstructuredConverter.ToUnstructured(pod)
	if err != nil {
		return false, fmt.Errorf("failed to convert pod %s/%s to unstructured: %w", pod.Namespace, pod.Name, err)
	}

	matched, err := evaluate(pr.program, map[string]any{PodVar: podInfo})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the Pod rule: %w", err)
	}

	return matched, nil
}

// ResultRule is the passIf expression of a ValidationTest.
type ResultRule struct {
	// program is the compiled expression.
	program cel.Program
}

// NewResultRule compiles the passIf expression of a ValidationTest, and fails when it cannot return a boolean.
func NewResultRule(expression string) (*ResultRule, error) {
	if err := CheckBooleanExpression(ResultVar, expression); err != nil {
		return nil, fmt.Errorf("failed to create the passIf rule: %w", err)
	}

	program, err := compile(ResultVar, expression)
	if err != nil {
		return nil, fmt.Errorf("failed to create the passIf rule: %w", err)
	}

	return &ResultRule{program: program}, nil
}

// Evaluate evaluates the expression against result: a map with the keys errorCode, metrics and message.
func (rr *ResultRule) Evaluate(result map[string]any) (bool, error) {
	passed, err := evaluate(rr.program, map[string]any{
		ResultVar: result,
	})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the passIf expression: %w", err)
	}

	return passed, nil
}

// nodeToUnstructured converts a Node to the CEL activation of a Node rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeToUnstructured
func nodeToUnstructured(node *corev1.Node) (map[string]any, error) {
	unstructuredObj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(node)
	if err != nil {
		return nil, fmt.Errorf("failed to convert node %s to unstructured: %w", node.Name, err)
	}

	restorePrunedMetadataMaps(unstructuredObj, node)

	return map[string]any{
		NodeVar: unstructuredObj,
	}, nil
}

// NodeFieldPaths returns the paths of the node that a Node rule reads, and false when no set of paths describes them.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeFieldPaths
func NodeFieldPaths(expression string) (fieldPaths [][]string, isComplete bool, err error) {
	_, checkedAst, err := typeCheck(NodeVar, expression)
	if err != nil {
		return nil, false, fmt.Errorf("failed to find the field paths: %w", err)
	}

	fieldPaths, isComplete = celfields.FieldPaths(checkedAst, NodeVar)

	return fieldPaths, isComplete, nil
}

// CheckBooleanExpression returns an error when expression cannot return a boolean in the environment of variable.
// NVSentinel: commons/pkg/celrule/celrule.go: CheckBooleanExpression
func CheckBooleanExpression(variable, expression string) error {
	_, checkedAst, err := typeCheck(variable, expression)
	if err != nil {
		return fmt.Errorf("failed to check the result type: %w", err)
	}

	outputType := checkedAst.OutputType()
	if allowsBooleanResult(outputType) {
		return nil
	}

	return fmt.Errorf("expression must return a boolean, got %s", outputType)
}

// compile parses and checks expression for variable, and returns its program.
// NVSentinel: commons/pkg/celrule/celrule.go: compile
func compile(variable, expression string) (cel.Program, error) {
	env, checkedAst, err := typeCheck(variable, expression)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the expression: %w", err)
	}

	program, err := env.Program(checkedAst)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the expression: %w", err)
	}

	return program, nil
}

// typeCheck parses and checks expression in the environment of variable, with the string extensions.
// NVSentinel: commons/pkg/celrule/celrule.go: typeCheck
// NVSentinel: commons/pkg/celrule/celrule.go: newEnv
func typeCheck(variable, expression string) (*cel.Env, *cel.Ast, error) {
	env, err := cel.NewEnv(
		cel.Variable(variable, cel.AnyType),
		ext.Strings(),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create CEL environment: %w", err)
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

// allowsBooleanResult reports whether outputType can be a boolean: bool, dyn or any.
// NVSentinel: commons/pkg/celrule/celrule.go: allowsBooleanResult
func allowsBooleanResult(outputType *cel.Type) bool {
	if outputType == nil {
		return false
	}

	return outputType.IsExactType(cel.BoolType) ||
		outputType.IsExactType(cel.DynType) ||
		outputType.IsExactType(cel.AnyType)
}

// evaluate runs program on activation, and returns its boolean result.
// NVSentinel: commons/pkg/celrule/celrule.go: evaluate
func evaluate(program cel.Program, activation map[string]any) (bool, error) {
	out, _, err := program.Eval(activation)
	if err != nil {
		return false, fmt.Errorf("failed to run the expression: %w", err)
	}

	result, ok := out.Value().(bool)
	if !ok {
		return false, fmt.Errorf("expression did not return a boolean: %v", out)
	}

	return result, nil
}

// restorePrunedMetadataMaps puts back as empty maps the labels and the annotations that a cache pruned to no key.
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
