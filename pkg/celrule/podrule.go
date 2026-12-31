package celrule

import (
	"context"
	"fmt"

	"github.com/google/cel-go/cel"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// PodRule is a compiled Pod rule.
// NVSentinel: commons/pkg/celrule/celrule.go: NodeRule
type PodRule struct {
	// program is the compiled rule.
	program cel.Program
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
