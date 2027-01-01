package celrule

// NVSentinel: commons/pkg/celrule/celrule.go

import (
	"context"
	"fmt"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/ext"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/runtime"
	apiservercel "k8s.io/apiserver/pkg/cel"
	"k8s.io/klog/v2"
)

// ProgramOptions returns the options of each program: the cost limit, and the checks of the end of the context.
func ProgramOptions() []cel.ProgramOption {
	return []cel.ProgramOption{cel.CostLimit(PerCallLimit), cel.InterruptCheckFrequency(CheckFrequency)}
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

// NewNodeRule compiles a Node rule, with the CEL options, such as the options of CriteriaOptions.
// NVSentinel: commons/pkg/celrule/celrule.go: NewNodeRule
func NewNodeRule(expression string, options ...cel.EnvOption) (*NodeRule, error) {
	klog.V(4).InfoS("Compile a Node rule", "expression", expression)

	program, err := compile(NodeVar, expression, options...)
	if err != nil {
		return nil, fmt.Errorf("failed to create the Node rule: %w", err)
	}

	return &NodeRule{program: program}, nil
}

// NodeActivation returns the variables of a Node rule for node and its ResourceSlices: convert them once for each rule.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: evaluateCriteriaWithSlices
func NodeActivation(node *corev1.Node, resourceSlices []resourcev1.ResourceSlice) (map[string]any, error) {
	activation, err := nodeToUnstructured(node)
	if err != nil {
		return nil, fmt.Errorf("failed to convert the node: %w", err)
	}

	resourceSliceMaps := make([]map[string]any, 0, len(resourceSlices))

	for _, resourceSlice := range resourceSlices {
		resourceSliceMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&resourceSlice)
		if err != nil {
			return nil, fmt.Errorf("failed to convert ResourceSlice %s to unstructured: %w", resourceSlice.Name, err)
		}

		resourceSliceMaps = append(resourceSliceMaps, resourceSliceMap)
	}

	activation[ResourceSlicesVar] = resourceSliceMaps

	return activation, nil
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

// NewPassIfRule compiles the passIf expression of a ValidationTest, and fails when it cannot return a boolean.
func NewPassIfRule(expression string) (*PassIfRule, error) {
	if err := CheckBooleanExpression(StatusVar, expression); err != nil {
		return nil, fmt.Errorf("failed to create the passIf rule: %w", err)
	}

	program, err := compile(StatusVar, expression)
	if err != nil {
		return nil, fmt.Errorf("failed to create the passIf rule: %w", err)
	}

	return &PassIfRule{program: program}, nil
}

// NewReportRule compiles the when expression of an override rule, and fails when its type is not bool.
// NVSentinel: commons/pkg/celevent/celevent.go: Compile
func NewReportRule(expression string) (*ReportRule, error) {
	env, checkedAst, err := typeCheck(ReportVar, expression, ext.Sets())
	if err != nil {
		return nil, fmt.Errorf("failed to compile the when expression: %w", err)
	}

	if outputType := checkedAst.OutputType(); !outputType.IsExactType(cel.BoolType) {
		return nil, fmt.Errorf("failed to compile the when expression: it returns %s, not a bool", outputType)
	}

	program, err := env.Program(checkedAst, ProgramOptions()...)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the when expression: %w", err)
	}

	return &ReportRule{program: program}, nil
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

// NodeFieldPaths returns the paths of the node that a Node rule with the options reads, and false for an unknown set.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeFieldPaths
func NodeFieldPaths(expression string, options ...cel.EnvOption) (fieldPaths [][]string, isComplete bool, err error) {
	_, checkedAst, err := typeCheck(NodeVar, expression, options...)
	if err != nil {
		return nil, false, fmt.Errorf("failed to find the field paths: %w", err)
	}

	fieldPaths, isComplete = FieldPaths(checkedAst, NodeVar)

	return fieldPaths, isComplete, nil
}

// CheckBooleanExpression returns an error when expression cannot return a boolean for variable and the options.
// NVSentinel: commons/pkg/celrule/celrule.go: CheckBooleanExpression
func CheckBooleanExpression(variable, expression string, options ...cel.EnvOption) error {
	_, checkedAst, err := typeCheck(variable, expression, options...)
	if err != nil {
		return fmt.Errorf("failed to check the result type: %w", err)
	}

	outputType := checkedAst.OutputType()
	if allowsBooleanResult(outputType) {
		return nil
	}

	return fmt.Errorf("expression must return a boolean, got %s", outputType)
}

// compile parses and checks expression for variable with the options, and returns its program with ProgramOptions.
// NVSentinel: commons/pkg/celrule/celrule.go: compile
func compile(variable, expression string, options ...cel.EnvOption) (cel.Program, error) {
	env, checkedAst, err := typeCheck(variable, expression, options...)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the expression: %w", err)
	}

	program, err := env.Program(checkedAst, ProgramOptions()...)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the expression: %w", err)
	}

	return program, nil
}

// typeCheck parses and checks expression in the environment of variable, with the string extensions and the options.
// NVSentinel: commons/pkg/celrule/celrule.go: typeCheck
// NVSentinel: commons/pkg/celrule/celrule.go: newEnv
func typeCheck(variable, expression string, options ...cel.EnvOption) (*cel.Env, *cel.Ast, error) {
	base, err := cel.NewEnv(append([]cel.EnvOption{ext.Strings()}, options...)...)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create CEL environment: %w", err)
	}

	declaration, err := declare(base, variable)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create CEL environment: %w", err)
	}

	env, err := base.Extend(declaration...)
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

// declare returns the declaration of variable in env: the type of its view for incident and report, else dyn.
func declare(env *cel.Env, variable string) ([]cel.EnvOption, error) {
	viewType, typed := viewTypes[variable]
	if !typed {
		return []cel.EnvOption{cel.Variable(variable, cel.AnyType)}, nil
	}

	providerOptions, err := apiservercel.NewDeclTypeProvider(viewType).EnvOptions(env.CELTypeProvider())
	if err != nil {
		return nil, fmt.Errorf("failed to declare the type of %s: %w", variable, err)
	}

	return append(providerOptions, cel.Variable(variable, viewType.CelType())), nil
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

// evaluate runs program on activation until the end of ctx, and returns its boolean result.
// NVSentinel: commons/pkg/celrule/celrule.go: evaluate
func evaluate(ctx context.Context, program cel.Program, activation map[string]any) (bool, error) {
	out, _, err := program.ContextEval(ctx, activation)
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
