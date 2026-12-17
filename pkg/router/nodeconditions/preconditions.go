package nodeconditions

// This file is step 1 of a pass: the preconditions, the deletion of the Incident, and the finalizer of the controller.
// The finalizer keeps a deleted Incident until step 4 removes the conditions of the Incident from the Node.

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// statusSubresource is the subresource of the conditions of a Node, in the managed fields of the Node.
const statusSubresource = "status"

// checkPreconditions is step 1. It reports whether the pass goes on to step 2, and whether the Incident must hold the
// finalizer of the controller. A pass that changes the finalizer ends: Reconcile writes the change. The step writes
// nothing, and it does not go on after an error.
//
// The finalizer comes in a pass of its own, before the first write to the Node. It stays while the Incident has a
// failure, or while the Node has a condition of the controller. The pass goes on only when the Node with the name of
// the Incident exists. The controller does not compare the UID of the Node: the TTL controller of the router deletes
// the Incident of a Node that is gone or replaced.
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (proceed, finalizer bool,
	err error) {
	finalizer = controllerutil.ContainsFinalizer(incident, v1alpha1.NodeConditionsFinalizer)
	if incident.DeletionTimestamp != nil {
		return r.checkDeleted(ctx, incident, finalizer)
	}

	node, err := r.cachedNode(ctx, incident.Name)
	if err != nil {
		return false, finalizer, err
	}

	if node == nil {
		klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node", incident.Name,
			"why", "the Node does not exist")

		return false, finalizer, nil
	}

	wanted := len(incident.Spec.Incidents) > 0 || ownsConditions(node)

	return wanted == finalizer, wanted, nil
}

// checkDeleted is step 1 for a deleted Incident. The deletion removes the conditions of the Incident from its Node. The
// pass goes on to step 2 while the Node has conditions of the controller, so step 4 removes them. Else the finalizer
// goes, and the pass ends. A Node that is gone has no condition. A new Node with the name of the Incident can have
// conditions of the controller: the pass removes them, as from the earlier Node.
//
// The cache can lag the first write of the controller to the Node. Thus a read of the API server confirms that the Node
// has no condition of the controller before the finalizer goes. finalizer reports whether the Incident has the
// finalizer of the controller.
func (r *Reconciler) checkDeleted(ctx context.Context, incident *v1alpha1.Incident, finalizer bool) (bool, bool,
	error) {
	cached, err := r.cachedNode(ctx, incident.Name)
	if err != nil {
		return false, finalizer, err
	}

	if cached != nil && ownsConditions(cached) {
		return true, finalizer, nil
	}

	if !finalizer {
		return false, false, nil
	}

	live, err := r.liveNode(ctx, incident.Name)
	if err != nil {
		return false, finalizer, err
	}

	if live != nil && ownsConditions(live) {
		klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node", incident.Name,
			"why", "the cache lags a write of the controller to the Node: the event of the write queues the next pass")

		return false, finalizer, nil
	}

	return false, false, nil
}

// cachedNode returns the Node with the given name from the cache, or nil when the cache does not have it. The Node
// holds only what [TransformNode] keeps. A new Node that the cache does not have yet gets a pass from the watch.
func (r *Reconciler) cachedNode(ctx context.Context, name string) (*corev1.Node, error) {
	node := &corev1.Node{}

	err := r.client.Get(ctx, client.ObjectKey{Name: name}, node)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read the Node %s from the cache: %w", name, err)
	}

	return node, nil
}

// liveNode reads the metadata of the Node with the given name from the API server, with its managed fields. It
// returns nil when the Node does not exist.
func (r *Reconciler) liveNode(ctx context.Context, name string) (*metav1.PartialObjectMetadata, error) {
	node := &metav1.PartialObjectMetadata{}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	err := r.live.Get(ctx, client.ObjectKey{Name: name}, node)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read the Node %s: %w", name, err)
	}

	return node, nil
}

// ownsConditions reports whether the field manager of the controller owns fields of the status of node: conditions
// that the controller applied. The API server removes the entry of a field manager that owns no field. Thus a
// condition with a type of the controller that only someone else owns does not count.
func ownsConditions(node metav1.Object) bool {
	return slices.ContainsFunc(node.GetManagedFields(), func(entry metav1.ManagedFieldsEntry) bool {
		return entry.Manager == Name && entry.Subresource == statusSubresource
	})
}
