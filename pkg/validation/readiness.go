package validation

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
)

// readinessApplies reports whether the readiness criteria apply to the request: a NewNode request, with criteria.
func (r *Reconciler) readinessApplies(validationRequest *incidentv1alpha1.ValidationRequest) bool {
	return validationRequest.Spec.Trigger == incidentv1alpha1.ValidationTriggerNewNode && len(r.Readiness.Items) > 0
}

// uncachedReadiness returns the failure of a NewNode request whose readiness criterion reads an uncached field, or "".
func (r *Reconciler) uncachedReadiness(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) string {
	uncached := r.Readiness.Uncached()
	if uncached == nil || !r.readinessApplies(validationRequest) {
		return ""
	}

	logger := klog.FromContext(ctx)
	logger.Info("ValidationRequest fails: a readiness criterion reads a field outside the cache",
		"criterion", uncached.Name,
		"field", uncached.Uncached)

	return fmt.Sprintf("the readiness criterion %s reads %s, a field outside the cache", uncached.Name, uncached.Uncached)
}

// evaluateCriteria returns the first readiness criterion of the request that node does not meet, or none.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: evaluateCriteria
func (r *Reconciler) evaluateCriteria(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	node *corev1.Node,
) (string, error) {
	if !r.readinessApplies(validationRequest) || r.Readiness.Uncached() != nil {
		return "", nil
	}

	var resourceSlices []resourcev1.ResourceSlice

	if r.Readiness.ResourceSlices.Enabled {
		var err error

		resourceSlices, err = healthcache.ResourceSlicesOf(ctx, r.Client, node.Name)
		if err != nil {
			return "", fmt.Errorf("failed to read the ResourceSlices of node %s: %w", node.Name, err)
		}
	}

	failedCriterion, err := r.Readiness.Evaluate(ctx, node, resourceSlices)
	if err != nil {
		return "", fmt.Errorf("failed to evaluate the readiness criteria on node %s: %w", node.Name, err)
	}

	return failedCriterion, nil
}
