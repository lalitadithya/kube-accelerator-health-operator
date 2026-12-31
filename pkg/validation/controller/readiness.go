package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// readinessApplies reports whether the readiness criteria apply to the request: a NewNode request, with criteria.
func (r *Reconciler) readinessApplies(validationRequest *incidentv1alpha1.ValidationRequest) bool {
	return validationRequest.Spec.Trigger == incidentv1alpha1.ValidationTriggerNewNode && len(r.Readiness.Items) > 0
}

// evaluateCriteria returns the first readiness criterion of the request that node does not meet, or none.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: evaluateCriteria
func (r *Reconciler) evaluateCriteria(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	node *corev1.Node,
) (string, error) {
	if !r.readinessApplies(validationRequest) {
		return "", nil
	}

	failedCriterion, err := r.Readiness.Evaluate(ctx, r.Client, node)
	if err != nil {
		return "", fmt.Errorf("failed to evaluate the readiness criteria on node %s: %w", node.Name, err)
	}

	return failedCriterion, nil
}
