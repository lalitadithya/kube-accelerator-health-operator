package validation

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// checkPreconditions is step 1: it skips a deleted request. Step 2 checks the nodes of a Pending request once a pass.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.Reconcile
func (r *Reconciler) checkPreconditions(validationRequest *incidentv1alpha1.ValidationRequest) bool {
	return validationRequest.DeletionTimestamp.IsZero()
}

// classifyPendingNodes splits the target nodes into ready and deleted nodes, and reports whether all others are ready.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.classifyPendingNodes
func (r *Reconciler) classifyPendingNodes(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) (existingNodes map[string]bool, deletedNodes []string, allReady bool, err error) {
	nodeNames := validationRequest.TargetNodeNames()
	existingNodes = make(map[string]bool, len(nodeNames))
	allReady = true

	for _, nodeName := range nodeNames {
		exists, ready, err := r.checkEligibility(ctx, validationRequest, nodeName)
		if err != nil {
			return nil, nil, false, fmt.Errorf("failed to check node %s: %w", nodeName, err)
		}

		switch {
		case !exists:
			deletedNodes = append(deletedNodes, nodeName)
		case !ready:
			allReady = false
		default:
			existingNodes[nodeName] = true
		}
	}

	return existingNodes, deletedNodes, allReady, nil
}

// checkEligibility reports whether the node exists, and whether it meets the readiness criteria of the request.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.addToSessionAndCheckEligibility
func (r *Reconciler) checkEligibility(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	nodeName string,
) (exists, ready bool, err error) {
	node := &corev1.Node{}

	exists, err = kubeclient.GetCachedOrLive(ctx, r.Client, r.APIReader, client.ObjectKey{Name: nodeName}, node)
	if err != nil {
		return false, false, fmt.Errorf("failed to read the node: %w", err)
	}

	if !exists {
		return false, false, nil
	}

	failedCriterion, err := r.evaluateCriteria(ctx, validationRequest, node)
	if err != nil {
		return true, false, fmt.Errorf("failed to check the readiness of the node: %w", err)
	}

	if len(failedCriterion) != 0 {
		klog.FromContext(ctx).Info("Node not ready, waiting", "node", nodeName, "criterion", failedCriterion)

		return true, false, nil
	}

	return true, true, nil
}

// forget removes the cleanup record of the deleted request name.
func (r *Reconciler) forget(name string) {
	r.cleanedMu.Lock()
	defer r.cleanedMu.Unlock()

	delete(r.cleaned, name)
}

// nodeState is what one pass knows of a node: whether it exists, and the first readiness criterion that it misses.
type nodeState struct {
	// exists tells that the node exists.
	exists bool
	// failedCriterion is the first readiness criterion that the node misses, or empty.
	failedCriterion string
}

// fetchDeletedAndNotReadyNodes returns the deleted nodes of group, and those that miss the criteria, from states first.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.fetchDeletedAndNotReadyNodes
func (r *Reconciler) fetchDeletedAndNotReadyNodes(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	group *incidentv1alpha1.TestGroupStatus,
	states map[string]nodeState,
) ([]string, []string, error) {
	var deletedNodes, nodesFailingReadiness []string

	for _, nodeName := range group.Nodes {
		state, known := states[nodeName]
		if !known {
			var err error

			if state, err = r.readNodeState(ctx, validationRequest, nodeName); err != nil {
				return nil, nil, err
			}

			states[nodeName] = state
		}

		switch {
		case !state.exists:
			deletedNodes = append(deletedNodes, nodeName)
		case state.failedCriterion != "":
			klog.FromContext(ctx).Info("Node not ready",
				"testGroup", group.Name,
				"node", nodeName,
				"criterion", state.failedCriterion)

			nodesFailingReadiness = append(nodesFailingReadiness, nodeName)
		}
	}

	return deletedNodes, nodesFailingReadiness, nil
}

// readNodeState reads the node, and the first readiness criterion of the request that it misses.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.fetchDeletedAndNotReadyNodes
func (r *Reconciler) readNodeState(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	nodeName string,
) (nodeState, error) {
	node := &corev1.Node{}

	exists, err := kubeclient.GetCachedOrLive(ctx, r.Client, r.APIReader, client.ObjectKey{Name: nodeName}, node)
	if err != nil {
		return nodeState{}, fmt.Errorf("failed to read node %s: %w", nodeName, err)
	}

	if !exists {
		return nodeState{}, nil
	}

	failedCriterion, err := r.evaluateCriteria(ctx, validationRequest, node)
	if err != nil {
		return nodeState{}, fmt.Errorf("failed to check the readiness of node %s: %w", nodeName, err)
	}

	return nodeState{exists: true, failedCriterion: failedCriterion}, nil
}
