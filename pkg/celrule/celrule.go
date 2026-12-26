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
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celfields"
)

// The cost limit and the interrupt checks of the evaluation of each program.
const (
	// PerCallLimit is the highest cost of one evaluation: an evaluation that costs more stops with an error.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/apis/cel/config.go: PerCallLimit
	PerCallLimit = 1000000

	// CheckFrequency is the number of iterations of a comprehension between two checks of the end of the context.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/apis/cel/config.go: CheckFrequency
	CheckFrequency = 100
)

// ProgramOptions returns the options of each program: the cost limit, and the checks of the end of the context.
func ProgramOptions() []cel.ProgramOption {
	return []cel.ProgramOption{cel.CostLimit(PerCallLimit), cel.InterruptCheckFrequency(CheckFrequency)}
}

// The CEL variables of the rules.
// NVSentinel: commons/pkg/celrule/celrule.go: EventVar
const (
	// IncidentVar is the CEL variable that an Incident rule reads.
	IncidentVar = "incident"
	// NodeVar is the CEL variable that a Node rule reads.
	NodeVar = "node"
	// PodVar is the CEL variable that a Pod rule reads.
	PodVar = "pod"
	// StatusVar is the CEL variable that the passIf expression of a ValidationTest reads: the status of a test runner.
	StatusVar = "status"
	// ReportVar is the CEL variable that an override rule reads: one incident of a call, as its IncidentReport has it.
	ReportVar = "report"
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

// Evaluate evaluates the rule against entry, one entry of an Incident, as the rule view of the entry.
// NVSentinel: commons/pkg/celrule/celrule.go: HealthEventRule.Evaluate
func (ir *IncidentRule) Evaluate(ctx context.Context, entry *incidentv1alpha1.IncidentEntry) (bool, error) {
	matched, err := evaluate(ctx, ir.program, map[string]any{IncidentVar: entryView(entry)})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the Incident rule: %w", err)
	}

	return matched, nil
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

// Evaluate evaluates the rule against node, and against its ResourceSlices for a rule with CriteriaOptions.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeRule.Evaluate
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: evaluateCriteriaWithSlices
func (nm *NodeRule) Evaluate(
	ctx context.Context,
	node *corev1.Node,
	resourceSlices []resourcev1.ResourceSlice,
) (bool, error) {
	activation, err := NodeActivation(node, resourceSlices)
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the Node rule: %w", err)
	}

	return nm.EvaluateActivation(ctx, activation)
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

// EvaluateActivation evaluates the rule against the variables of NodeActivation.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeRule.Evaluate
func (nm *NodeRule) EvaluateActivation(ctx context.Context, activation map[string]any) (bool, error) {
	klog.V(5).InfoS("Evaluate a Node rule")

	matched, err := evaluate(ctx, nm.program, activation)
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
func (pr *PodRule) Evaluate(ctx context.Context, pod *corev1.Pod) (bool, error) {
	podInfo, err := runtime.DefaultUnstructuredConverter.ToUnstructured(pod)
	if err != nil {
		return false, fmt.Errorf("failed to convert pod %s/%s to unstructured: %w", pod.Namespace, pod.Name, err)
	}

	matched, err := evaluate(ctx, pr.program, map[string]any{PodVar: podInfo})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the Pod rule: %w", err)
	}

	return matched, nil
}

// PassIfRule is the passIf expression of a ValidationTest.
type PassIfRule struct {
	// program is the compiled expression.
	program cel.Program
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

// Evaluate evaluates the expression against status: the status of the resource of a run of a test runner.
func (pr *PassIfRule) Evaluate(ctx context.Context, status map[string]any) (bool, error) {
	passed, err := evaluate(ctx, pr.program, map[string]any{
		StatusVar: status,
	})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the passIf expression: %w", err)
	}

	return passed, nil
}

// ReportRule is the when expression of an override rule of the incident service.
// NVSentinel: commons/pkg/celevent/celevent.go: Filter
type ReportRule struct {
	// program is the compiled expression.
	program cel.Program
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

// Evaluate evaluates the expression against report: an incident of a call as ReportView returns it.
// NVSentinel: commons/pkg/celevent/celevent.go: Filter.Matches
func (rr *ReportRule) Evaluate(ctx context.Context, report map[string]any) (bool, error) {
	matched, err := evaluate(ctx, rr.program, map[string]any{ReportVar: report})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the when expression: %w", err)
	}

	return matched, nil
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

	fieldPaths, isComplete = celfields.FieldPaths(checkedAst, NodeVar)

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
	env, err := cel.NewEnv(append(
		[]cel.EnvOption{
			cel.Variable(variable, cel.AnyType),
			ext.Strings(),
		},
		options...,
	)...)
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
