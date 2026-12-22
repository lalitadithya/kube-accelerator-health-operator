package nodeconditions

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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// statusSubresource is the subresource of the conditions of a Node, in the managed fields of the Node.
const statusSubresource = "status"

// checkPreconditions is step 1: it reports whether the pass goes on, and whether the Incident needs the finalizer.
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (proceed, finalizer bool,
	err error) {
	finalizer = controllerutil.ContainsFinalizer(incident, v1alpha1.NodeConditionsFinalizer)
	if incident.DeletionTimestamp != nil {
		if proceed, finalizer, err = r.checkDeleted(ctx, incident); err != nil {
			return false, finalizer, fmt.Errorf("failed to check the deleted Incident: %w", err)
		}

		return proceed, finalizer, nil
	}

	node, err := r.cachedNode(ctx, v1alpha1.NodeName(&incident.Spec))
	if err != nil {
		return false, finalizer, fmt.Errorf("failed to find the Node: %w", err)
	}

	if node == nil {
		klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node",
			v1alpha1.NodeName(&incident.Spec), "why", "the Node does not exist")

		return false, finalizer, nil
	}

	wanted := len(incident.Spec.Incidents) > 0
	if !wanted {
		if wanted, err = r.ownsLiveConditions(ctx, v1alpha1.NodeName(&incident.Spec)); err != nil {
			return false, finalizer, fmt.Errorf("failed to check the live Node: %w", err)
		}
	}

	if !wanted && !finalizer {
		klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node",
			v1alpha1.NodeName(&incident.Spec), "why",
			"the Incident has no failure, and the Node has no condition of the controller")

		return false, false, nil
	}

	return wanted == finalizer, wanted, nil
}

// checkDeleted is step 1 for a deleted Incident: the pass goes on while the live Node has conditions of the controller.
func (r *Reconciler) checkDeleted(ctx context.Context, incident *v1alpha1.Incident) (bool, bool, error) {
	finalizer := controllerutil.ContainsFinalizer(incident, v1alpha1.NodeConditionsFinalizer)

	owned, err := r.ownsLiveConditions(ctx, v1alpha1.NodeName(&incident.Spec))
	if err != nil {
		return false, finalizer, fmt.Errorf("failed to check the live Node: %w", err)
	}

	return owned, owned && finalizer, nil
}

// ownsLiveConditions reports whether the controller owns fields of the status of the Node, from the API server.
func (r *Reconciler) ownsLiveConditions(ctx context.Context, name string) (bool, error) {
	live, err := r.liveNode(ctx, name)
	if err != nil {
		return false, fmt.Errorf("failed to read the managed fields: %w", err)
	}

	return live != nil && ownsConditions(live), nil
}

// cachedNode returns the Node with the given name from the cache, or nil when the cache does not have it.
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

// liveNode returns the metadata of the named Node from the API server, with its managed fields, or nil when it is gone.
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

// ownsConditions reports whether the field manager of the controller owns fields of the status of node.
func ownsConditions(node metav1.Object) bool {
	return slices.ContainsFunc(node.GetManagedFields(), func(entry metav1.ManagedFieldsEntry) bool {
		return entry.Manager == Name && entry.Subresource == statusSubresource
	})
}
