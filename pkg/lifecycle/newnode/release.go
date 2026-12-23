package newnode

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

// planGateRemoval returns the Node without the gate taint: the plan of the pass.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: applySchedulingGateRelease
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: removeConfiguredTaints
func (r *GateReconciler) planGateRemoval(node *corev1.Node) *corev1.Node {
	released := node.DeepCopy()
	released.Spec.Taints = slices.DeleteFunc(released.Spec.Taints, func(taint corev1.Taint) bool {
		return r.gate != nil && taintMatches(taint, r.gate)
	})

	return released
}

// applyGateRemoval waits for the end of the request and the readiness criteria, then patches the Node to released.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.releaseNodesOnCompletion
func (r *GateReconciler) applyGateRemoval(ctx context.Context, node *corev1.Node, requestName string,
	released *corev1.Node) (*corev1.NodeCondition, time.Duration, error) {
	logger := klog.FromContext(ctx)
	validationRequest := &v1alpha1.ValidationRequest{}

	exists, err := kubeclient.GetCachedOrLive(ctx, r.client, r.reader, client.ObjectKey{Name: requestName},
		validationRequest)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to read the ValidationRequest: %w", err)
	}

	switch {
	case !exists:
		logger.Info("The ValidationRequest of the Node is gone, so the Node keeps its gate taint")

		return result(corev1.ConditionFalse, v1alpha1.ReasonFailed, requestName, "the ValidationRequest is gone"), 0, nil
	case !slices.ContainsFunc(validationRequest.OwnerReferences, func(owner metav1.OwnerReference) bool {
		return owner.UID == node.UID
	}):
		logger.Info("The ValidationRequest is of an earlier Node with this name, so the Node keeps its gate taint")

		return result(corev1.ConditionFalse, v1alpha1.ReasonFailed, requestName,
			"the ValidationRequest is of an earlier Node with this name"), 0, nil
	case validationRequest.Status.Phase == v1alpha1.ValidationPhaseFailed:
		logger.Info("The ValidationRequest of the Node failed, so the Node keeps its gate taint")

		return failedResult(validationRequest, node.Name), 0, nil
	case validationRequest.Status.Phase != v1alpha1.ValidationPhaseSucceeded:
		logger.V(4).Info("The ValidationRequest of the Node runs", "phase", validationRequest.Status.Phase)

		return nil, 0, nil
	}

	return r.releaseNode(ctx, node, requestName, released)
}

// releaseNode patches the Node of a succeeded request to released, when the cached Node meets the readiness criteria.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.checkNodesReadyForRelease
func (r *GateReconciler) releaseNode(ctx context.Context, node *corev1.Node, requestName string,
	released *corev1.Node) (*corev1.NodeCondition, time.Duration, error) {
	if uncached := r.criteria.Uncached(); uncached != nil {
		klog.FromContext(ctx).Info("The Node keeps its gate taint: a readiness criterion reads a field outside the "+
			"cache", "criterion", uncached.Name, "field", uncached.Uncached)

		return result(corev1.ConditionFalse, v1alpha1.ReasonFailed, requestName, fmt.Sprintf(
			"the readiness criterion %s reads %s, a field outside the cache", uncached.Name, uncached.Uncached)), 0, nil
	}

	failedCriterion, err := r.evaluateCriteria(ctx, node)
	if err != nil {
		return nil, 0, err
	}

	if failedCriterion != "" {
		klog.FromContext(ctx).Info("Node not ready, waiting", "criterion", failedCriterion)

		return result(corev1.ConditionUnknown, v1alpha1.ReasonInProgress, requestName,
			"the tests passed; waiting for the readiness criterion "+failedCriterion), readiness.RecheckPeriod, nil
	}

	if err := r.patchNode(ctx, node, released); err != nil {
		return nil, 0, err
	}

	return result(corev1.ConditionTrue, v1alpha1.ReasonSucceeded, requestName,
		"the tests passed, and the gate taint is removed"), 0, nil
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

	if patch == nil {
		klog.FromContext(ctx).V(2).Info("The Node has no gate taint to remove")

		return nil
	}

	if err := r.client.Patch(ctx, released, client.RawPatch(types.MergePatchType, patch),
		client.FieldOwner(Name)); err != nil {
		return fmt.Errorf("failed to remove the gate taint of the Node: %w", err)
	}

	klog.FromContext(ctx).Info("Removed the gate taint of the Node", "taint", r.gate.ToString())

	return nil
}

// failedResult returns NewNodeValidated False for a failed request: the tests that the node did not pass, if any.
func failedResult(validationRequest *v1alpha1.ValidationRequest, node string) *corev1.NodeCondition {
	var tests []string

	for _, testResult := range validationRequest.Status.Results {
		if testResult.Target == node && testResult.Outcome != v1alpha1.ValidationOutcomePassed {
			tests = append(tests, testResult.Test)
		}
	}

	if len(tests) == 0 {
		return result(corev1.ConditionFalse, v1alpha1.ReasonFailed, validationRequest.Name,
			"the ValidationRequest failed on other nodes")
	}

	slices.Sort(tests)

	return result(corev1.ConditionFalse, v1alpha1.ReasonFailed, validationRequest.Name,
		"failed tests: "+strings.Join(slices.Compact(tests), ", "))
}

// result returns NewNodeValidated with the status, the reason, and a message of the ValidationRequest name and detail.
func result(status corev1.ConditionStatus, reason, name, detail string) *corev1.NodeCondition {
	return &corev1.NodeCondition{Type: v1alpha1.NodeConditionNewNodeValidated, Status: status, Reason: reason,
		Message: conditionMessage(name, detail)}
}
