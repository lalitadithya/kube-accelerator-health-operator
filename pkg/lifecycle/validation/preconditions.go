package validation

import (
	"context"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions is step 1: it skips a deleted request, and a Pending request whose node another request holds.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.Reconcile
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcilePending
func (r *Reconciler) checkPreconditions(ctx context.Context, validationRequest *v1alpha1.ValidationRequest) (bool,
	error) {
	if !validationRequest.DeletionTimestamp.IsZero() {
		return false, nil
	}

	if validationRequest.Status.Phase != v1alpha1.ValidationPhasePending {
		return true, nil
	}

	existingNodes, _, err := r.classifyPendingNodes(ctx, validationRequest)
	if err != nil {
		return false, err
	}

	held, err := r.nodesHeld(ctx, validationRequest, existingNodes)

	return !held && err == nil, err
}

// nodesHeld reports whether another request runs on one of nodes, the nodes of the request that exist.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.addToSessionAndCheckEligibility
func (r *Reconciler) nodesHeld(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	nodes map[string]bool) (bool, error) {
	holder, err := r.nodeHolder(ctx, validationRequest, nodes)
	if err != nil || holder == "" {
		return false, err
	}

	klog.FromContext(ctx).Info("Node claimed by another validation request, waiting",
		"activeValidationRequest", holder)

	return true, nil
}

// classifyPendingNodes splits the target nodes of the request into the nodes that exist and the deleted nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.classifyPendingNodes
func (r *Reconciler) classifyPendingNodes(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (existingNodes map[string]bool, deletedNodes []string, err error) {
	nodes := validationRequest.TargetNodeNames()
	existingNodes = make(map[string]bool, len(nodes))

	for _, name := range nodes {
		exists, err := r.nodeExists(ctx, name)
		if err != nil {
			return nil, nil, err
		}

		if !exists {
			deletedNodes = append(deletedNodes, name)

			continue
		}

		existingNodes[name] = true
	}

	return existingNodes, deletedNodes, nil
}

// nodeHolder returns the name of another request that runs on one of nodes, or "" when the nodes are free.
func (r *Reconciler) nodeHolder(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	nodes map[string]bool) (string, error) {
	for _, node := range slices.Sorted(maps.Keys(nodes)) {
		list := &v1alpha1.ValidationRequestList{}
		if err := r.List(ctx, list, client.MatchingFields{stage.ValidationRequestNodeField: node}); err != nil {
			return "", fmt.Errorf("list the ValidationRequests of node %q: %w", node, err)
		}

		claimed := r.claimOf(node)

		for _, other := range list.Items {
			if other.UID == validationRequest.UID || other.DeletionTimestamp != nil {
				continue
			}

			if holdsNode(&other, claimed) {
				return other.Name, nil
			}
		}
	}

	return "", nil
}

// holdsNode reports whether other holds a node: it is Running, or it is the claimed request and has not ended.
func holdsNode(other *v1alpha1.ValidationRequest, claimed types.UID) bool {
	switch other.Status.Phase {
	case v1alpha1.ValidationPhaseRunning:
		return true
	case v1alpha1.ValidationPhaseSucceeded, v1alpha1.ValidationPhaseFailed:
		return false
	case v1alpha1.ValidationPhasePending:
		fallthrough
	default:
		return other.UID == claimed
	}
}

// claim records that the request runs on its nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.setActiveValidationRequest
func (r *Reconciler) claim(validationRequest *v1alpha1.ValidationRequest) {
	r.claimsMu.Lock()
	defer r.claimsMu.Unlock()

	for _, node := range validationRequest.TargetNodeNames() {
		r.claims[node] = validationRequest.UID
	}
}

// claimOf returns the UID of the request that the controller started last on node.
func (r *Reconciler) claimOf(node string) types.UID {
	r.claimsMu.Lock()
	defer r.claimsMu.Unlock()

	return r.claims[node]
}

// fetchDeletedNodes returns the nodes of the test group g that no longer exist.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.fetchDeletedAndNotReadyNodes
func (r *Reconciler) fetchDeletedNodes(ctx context.Context, g *v1alpha1.TestGroupStatus) ([]string, error) {
	var deletedNodes []string

	for _, nodeName := range g.Nodes {
		exists, err := r.nodeExists(ctx, nodeName)
		if err != nil {
			return nil, err
		}

		if !exists {
			deletedNodes = append(deletedNodes, nodeName)
		}
	}

	return deletedNodes, nil
}

// nodeExists reports whether the node exists in the cache, or else in the API server.
func (r *Reconciler) nodeExists(ctx context.Context, name string) (bool, error) {
	return kubeclient.GetCachedOrLive(ctx, r.Client, r.APIReader, client.ObjectKey{Name: name}, &corev1.Node{})
}
