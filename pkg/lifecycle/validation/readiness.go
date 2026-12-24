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

// failUncachedReadiness fails a group of a NewNode request when a readiness criterion reads a field outside the cache.
func (r *Reconciler) failUncachedReadiness(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	group *incidentv1alpha1.TestGroupStatus,
) bool {
	uncached := r.Readiness.Uncached()
	if uncached == nil || !r.readinessApplies(validationRequest) {
		return false
	}

	logger := klog.FromContext(ctx)
	logger.Info("TestGroup failed: a readiness criterion reads a field outside the cache",
		"testGroup", group.Name,
		"criterion", uncached.Name,
		"field", uncached.Uncached)

	group.Phase = incidentv1alpha1.ValidationPhaseFailed
	recordResults(validationRequest, group, testReport{
		outcome: incidentv1alpha1.ValidationOutcomeUnknown,
		message: fmt.Sprintf(
			"the readiness criterion %s reads %s, a field outside the cache",
			uncached.Name,
			uncached.Uncached,
		),
	})

	return true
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
