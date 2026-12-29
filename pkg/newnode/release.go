package newnode

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

// planGateRemoval returns the Node without the gate taint: the plan of the pass.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: applySchedulingGateRelease
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: removeConfiguredTaints
func (r *GateReconciler) planGateRemoval(node *corev1.Node) *corev1.Node {
	released := node.DeepCopy()
	if r.gate == nil {
		return released
	}

	var keptTaints []corev1.Taint

	for _, taint := range released.Spec.Taints {
		if !taintMatches(taint, r.gate) {
			keptTaints = append(keptTaints, taint)
		}
	}

	released.Spec.Taints = keptTaints

	return released
}

// applyGateRemoval waits for the end of the request and the readiness criteria, then patches the Node to released.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.releaseNodesOnCompletion
func (r *GateReconciler) applyGateRemoval(
	ctx context.Context,
	node *corev1.Node,
	validationRequestName string,
	released *corev1.Node,
) (*corev1.NodeCondition, time.Duration, error) {
	logger := klog.FromContext(ctx)
	validationRequest := &incidentv1alpha1.ValidationRequest{}
	key := client.ObjectKey{Name: validationRequestName}

	exists, err := kubeclient.GetCachedOrLive(ctx, r.client, r.apiReader, key, validationRequest)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to read the ValidationRequest: %w", err)
	}

	switch {
	case !exists:
		logger.Info("The ValidationRequest of the Node is gone, so the Node keeps its gate taint")

		gone := resultCondition(
			corev1.ConditionFalse,
			incidentv1alpha1.ReasonFailed,
			validationRequestName,
			"the ValidationRequest is gone",
		)

		return gone, 0, nil
	case !hasOwner(validationRequest, node.UID):
		logger.Info("The ValidationRequest is of an earlier Node with this name, so the Node keeps its gate taint")

		earlierNode := resultCondition(
			corev1.ConditionFalse,
			incidentv1alpha1.ReasonFailed,
			validationRequestName,
			"the ValidationRequest is of an earlier Node with this name",
		)

		return earlierNode, 0, nil
	case validationRequest.Status.Phase == incidentv1alpha1.ValidationPhaseFailed:
		logger.Info("The ValidationRequest of the Node failed, so the Node keeps its gate taint")

		return failedCondition(validationRequest, node.Name), 0, nil
	case validationRequest.Status.Phase != incidentv1alpha1.ValidationPhaseSucceeded:
		logger.V(4).Info("The ValidationRequest of the Node runs", "phase", validationRequest.Status.Phase)

		running := resultCondition(
			corev1.ConditionUnknown,
			incidentv1alpha1.ReasonInProgress,
			validationRequestName,
			requestedDetail,
		)

		return running, 0, nil
	}

	return r.releaseNode(ctx, node, validationRequest, released)
}

// hasOwner reports whether the ValidationRequest has an owner reference with the UID.
func hasOwner(validationRequest *incidentv1alpha1.ValidationRequest, uid types.UID) bool {
	for _, owner := range validationRequest.OwnerReferences {
		if owner.UID == uid {
			return true
		}
	}

	return false
}

// releaseNode patches the Node of a succeeded request to released, when the cached Node meets the readiness criteria.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.checkNodesReadyForRelease
func (r *GateReconciler) releaseNode(
	ctx context.Context,
	node *corev1.Node,
	validationRequest *incidentv1alpha1.ValidationRequest,
	released *corev1.Node,
) (*corev1.NodeCondition, time.Duration, error) {
	logger := klog.FromContext(ctx)
	validationRequestName := validationRequest.Name

	testsResult := "the tests passed"
	if skipped := validationRequest.Status.Skipped; skipped != nil && len(skipped.Tests) > 0 {
		testsResult = "the tests passed, the request skipped the tests " + strings.Join(skipped.Tests, " and ")
	}

	if uncached := r.criteria.Uncached(); uncached != nil {
		logger.Info("The Node keeps its gate taint: a readiness criterion reads a field outside the cache",
			"criterion", uncached.Name,
			"field", uncached.Uncached)

		message := fmt.Sprintf(
			"the readiness criterion %s reads %s, a field outside the cache",
			uncached.Name,
			uncached.Uncached,
		)

		return resultCondition(corev1.ConditionFalse, incidentv1alpha1.ReasonFailed, validationRequestName, message), 0, nil
	}

	failedCriterion, err := r.evaluateCriteria(ctx, node)
	if err != nil {
		return nil, 0, err
	}

	if failedCriterion != "" {
		logger.Info("Node not ready, waiting", "criterion", failedCriterion)

		waiting := resultCondition(
			corev1.ConditionUnknown,
			incidentv1alpha1.ReasonInProgress,
			validationRequestName,
			testsResult+"; waiting for the readiness criterion "+failedCriterion,
		)

		return waiting, readiness.RecheckPeriod, nil
	}

	if err := r.patchNode(ctx, node, released); err != nil {
		return nil, 0, err
	}

	succeeded := resultCondition(
		corev1.ConditionTrue,
		incidentv1alpha1.ReasonSucceeded,
		validationRequestName,
		testsResult+", and the gate taint is removed",
	)

	return succeeded, 0, nil
}

// evaluateCriteria returns the first readiness criterion that the Node and its ResourceSlices do not meet, or none.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: evaluateCriteria
func (r *GateReconciler) evaluateCriteria(ctx context.Context, node *corev1.Node) (string, error) {
	var resourceSlices []resourcev1.ResourceSlice

	if r.criteria.ResourceSlices.Enabled {
		var err error

		resourceSlices, err = healthcache.ResourceSlicesOf(ctx, r.client, node.Name)
		if err != nil {
			return "", fmt.Errorf("failed to read the ResourceSlices of the Node: %w", err)
		}
	}

	failedCriterion, err := r.criteria.Evaluate(ctx, node, resourceSlices)
	if err != nil {
		return "", fmt.Errorf("failed to evaluate the readiness criteria on the Node: %w", err)
	}

	return failedCriterion, nil
}

// patchNode patches the Node to released with the resourceVersion of the cached Node, so a newer Node gets a conflict.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.patchNodeWithRetry
func (r *GateReconciler) patchNode(ctx context.Context, cached, released *corev1.Node) error {
	patch, err := kubeclient.VersionedNodeMergePatch(cached, released)
	if err != nil {
		return fmt.Errorf("failed to build the patch of the Node: %w", err)
	}

	logger := klog.FromContext(ctx)

	if patch == nil {
		logger.V(2).Info("The Node has no gate taint to remove")

		return nil
	}

	rawPatch := client.RawPatch(types.MergePatchType, patch)

	err = r.client.Patch(ctx, released, rawPatch, client.FieldOwner(GateName))
	if err != nil {
		return fmt.Errorf("failed to remove the gate taint of the Node: %w", err)
	}

	logger.Info("Removed the gate taint of the Node", "taint", r.gate.ToString())

	return nil
}

// failedCondition returns NewNodeValidated False for a failed request: the tests that the node did not pass, if any.
func failedCondition(validationRequest *incidentv1alpha1.ValidationRequest, nodeName string) *corev1.NodeCondition {
	var failedTests []string

	for _, testResult := range validationRequest.Status.Results {
		failedOnNode := testResult.Target == nodeName && testResult.Outcome != incidentv1alpha1.ValidationOutcomePassed
		if failedOnNode {
			failedTests = append(failedTests, testResult.Test)
		}
	}

	if len(failedTests) == 0 {
		return resultCondition(
			corev1.ConditionFalse,
			incidentv1alpha1.ReasonFailed,
			validationRequest.Name,
			"the ValidationRequest failed on other nodes",
		)
	}

	slices.Sort(failedTests)

	return resultCondition(
		corev1.ConditionFalse,
		incidentv1alpha1.ReasonFailed,
		validationRequest.Name,
		"failed tests: "+strings.Join(slices.Compact(failedTests), ", "),
	)
}

// resultCondition returns NewNodeValidated with status and reason, and a message of the ValidationRequest and detail.
func resultCondition(
	status corev1.ConditionStatus,
	reason string,
	validationRequestName string,
	detail string,
) *corev1.NodeCondition {
	return &corev1.NodeCondition{
		Type:    incidentv1alpha1.NodeConditionNewNodeValidated,
		Status:  status,
		Reason:  reason,
		Message: conditionMessage(validationRequestName, detail),
	}
}
