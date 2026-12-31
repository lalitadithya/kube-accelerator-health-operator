package gate

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	newnodenode "github.com/lalitadithya/kube-accelerator-health-operator/pkg/newnode/node"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// planGateRemoval returns the Node without the gate taint: the plan of the reconcile.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: applySchedulingGateRelease
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: removeConfiguredTaints
func (r *Reconciler) planGateRemoval(node *corev1.Node) *corev1.Node {
	withoutGate := node.DeepCopy()
	if r.gate == nil {
		return withoutGate
	}

	var keptTaints []corev1.Taint

	for _, taint := range withoutGate.Spec.Taints {
		if !newnodenode.TaintMatches(taint, r.gate) {
			keptTaints = append(keptTaints, taint)
		}
	}

	withoutGate.Spec.Taints = keptTaints

	return withoutGate
}

// applyGateRemoval waits for the end of the request and the readiness criteria, then removes the gate taint.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.releaseNodesOnCompletion
func (r *Reconciler) applyGateRemoval(
	ctx context.Context,
	node *corev1.Node,
	validationRequestName string,
	withoutGate *corev1.Node,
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
			newnodenode.RequestedDetail,
		)

		return running, 0, nil
	}

	return r.removeGate(ctx, node, validationRequest, withoutGate)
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

// removeGate removes the gate taint of the Node of a succeeded request, when the cached Node meets the criteria.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.checkNodesReadyForRelease
func (r *Reconciler) removeGate(
	ctx context.Context,
	node *corev1.Node,
	validationRequest *incidentv1alpha1.ValidationRequest,
	withoutGate *corev1.Node,
) (*corev1.NodeCondition, time.Duration, error) {
	logger := klog.FromContext(ctx)
	validationRequestName := validationRequest.Name

	testsResult := "the tests passed"
	if skipped := validationRequest.Status.Skipped; skipped != nil && len(skipped.Tests) > 0 {
		testsResult = "the tests passed, the request skipped the tests " + strings.Join(skipped.Tests, " and ")
	}

	failedCriterion, err := r.criteria.Evaluate(ctx, r.client, node)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to evaluate the readiness criteria on the Node: %w", err)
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

	if err := r.patchNode(ctx, node, withoutGate); err != nil {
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

// patchNode removes the gate taint with the resourceVersion of the cached Node, so a newer Node gets a conflict.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.patchNodeWithRetry
func (r *Reconciler) patchNode(ctx context.Context, cached, withoutGate *corev1.Node) error {
	patch, err := kubeclient.VersionedNodeMergePatch(cached, withoutGate)
	if err != nil {
		return fmt.Errorf("failed to build the patch of the Node: %w", err)
	}

	logger := klog.FromContext(ctx)

	if patch == nil {
		logger.V(2).Info("The Node has no gate taint to remove")

		return nil
	}

	rawPatch := client.RawPatch(types.MergePatchType, patch)

	err = r.client.Patch(ctx, withoutGate, rawPatch, client.FieldOwner(sharedtypes.NewNodeGateController))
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
		Message: newnodenode.ConditionMessage(validationRequestName, detail),
	}
}
