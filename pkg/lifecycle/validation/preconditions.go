package validation

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// checkPreconditions is step 1: it skips a deleted request, and a Pending request whose node is not ready or is held.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.Reconcile
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcilePending
func (r *Reconciler) checkPreconditions(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) (bool, error) {
	if !validationRequest.DeletionTimestamp.IsZero() {
		return false, nil
	}

	if validationRequest.Status.Phase != incidentv1alpha1.ValidationPhasePending {
		return true, nil
	}

	_, _, allReady, err := r.classifyPendingNodes(ctx, validationRequest)
	if err != nil {
		return false, fmt.Errorf("failed to read the target nodes: %w", err)
	}

	return allReady, nil
}

// nodeHeld reports whether another request runs on the node.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.addToSessionAndCheckEligibility
func (r *Reconciler) nodeHeld(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	nodeName string,
) (bool, error) {
	list := &incidentv1alpha1.ValidationRequestList{}
	nodeField := client.MatchingFields{healthcache.ValidationRequestNodeField: nodeName}

	if err := r.List(ctx, list, nodeField); err != nil {
		return false, fmt.Errorf("failed to list the ValidationRequests of node %s: %w", nodeName, err)
	}

	claimed := r.claimOf(nodeName)

	for _, other := range list.Items {
		if other.UID == validationRequest.UID || other.DeletionTimestamp != nil {
			continue
		}

		if holdsNode(&other, claimed) {
			logger := klog.FromContext(ctx)
			logger.Info("Node claimed by another validation request, waiting",
				"node", nodeName,
				"activeValidationRequest", other.Name)

			return true, nil
		}
	}

	return false, nil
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

// checkEligibility reports whether the node exists, and whether no other request holds it and it meets the criteria.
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

	held, err := r.nodeHeld(ctx, validationRequest, nodeName)
	if err != nil {
		return true, false, fmt.Errorf("failed to check the claims of the node: %w", err)
	}

	if held {
		return true, false, nil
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

// holdsNode reports whether other holds a node: it is Running, or it is the claimed request and has not ended.
func holdsNode(other *incidentv1alpha1.ValidationRequest, claimed types.UID) bool {
	switch other.Status.Phase {
	case incidentv1alpha1.ValidationPhaseRunning:
		return true
	case incidentv1alpha1.ValidationPhaseSucceeded, incidentv1alpha1.ValidationPhaseFailed:
		return false
	case incidentv1alpha1.ValidationPhasePending:
		fallthrough
	default:
		return other.UID == claimed
	}
}

// claim records that the request runs on its nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.setActiveValidationRequest
func (r *Reconciler) claim(validationRequest *incidentv1alpha1.ValidationRequest) {
	r.claimsMu.Lock()
	defer r.claimsMu.Unlock()

	for _, nodeName := range validationRequest.TargetNodeNames() {
		r.claims[nodeName] = validationRequest.UID
	}
}

// claimOf returns the UID of the request that the controller started last on node.
func (r *Reconciler) claimOf(nodeName string) types.UID {
	r.claimsMu.Lock()
	defer r.claimsMu.Unlock()

	return r.claims[nodeName]
}

// fetchDeletedAndNotReadyNodes returns the nodes of group that no longer exist, and those that miss the criteria.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.fetchDeletedAndNotReadyNodes
func (r *Reconciler) fetchDeletedAndNotReadyNodes(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	group *incidentv1alpha1.TestGroupStatus,
) ([]string, []string, error) {
	var deletedNodes, nodesFailingReadiness []string

	for _, nodeName := range group.Nodes {
		node := &corev1.Node{}

		exists, err := kubeclient.GetCachedOrLive(ctx, r.Client, r.APIReader, client.ObjectKey{Name: nodeName}, node)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to read node %s: %w", nodeName, err)
		}

		if !exists {
			deletedNodes = append(deletedNodes, nodeName)

			continue
		}

		failedCriterion, err := r.evaluateCriteria(ctx, validationRequest, node)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to check the readiness of node %s: %w", nodeName, err)
		}

		if len(failedCriterion) != 0 {
			klog.FromContext(ctx).Info("Node not ready", "testGroup", group.Name, "node", nodeName, "criterion", failedCriterion)

			nodesFailingReadiness = append(nodesFailingReadiness, nodeName)
		}
	}

	return deletedNodes, nodesFailingReadiness, nil
}
