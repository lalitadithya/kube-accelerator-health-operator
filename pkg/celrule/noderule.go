package celrule

import (
	"context"
	"fmt"

	"github.com/google/cel-go/cel"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/klog/v2"
)

// NodeRule is a compiled Node rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeRule
type NodeRule struct {
	// program is the compiled rule.
	program cel.Program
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
