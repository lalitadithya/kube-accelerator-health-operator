package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// maxRequeueInterval is the longest wait before the next pass of an Incident that no TTL rule deletes.
// NVSentinel: janitor/pkg/ttl/ttl.go: maxRequeueInterval
const maxRequeueInterval = time.Hour

// expired is the check of case 2: it reports whether a TTL rule deletes the Incident, and logs the rule.
// Kubernetes: pkg/controller/podgc/gc_controller.go: PodGCController.gcOrphaned
// Kubernetes: pkg/controller/podgc/gc_controller.go: PodGCController.discoverDeletedNodes
func (r *Reconciler) expired(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	logger := klog.FromContext(ctx).WithValues("node", v1alpha1.NodeName(&incident.Spec))

	uid, err := r.nodeUID(ctx, incident)
	if err != nil {
		return false, fmt.Errorf("failed to find the UID of the Node: %w", err)
	}

	switch {
	case uid == "":
		logger.V(2).Info("Decided to delete the Incident: the Node does not exist")
	case incident.Spec.NodeMeta != nil && incident.Spec.NodeMeta.UID != uid:
		logger.V(2).Info("Decided to delete the Incident: a new Node with the same name replaced the Node")
	case v1alpha1.IncidentResolved(&incident.Spec) &&
		stage.Reports(incident, v1alpha1.ConditionQuarantined, v1alpha1.ReasonUnquarantined):
		logger.V(2).Info("Decided to delete the Incident: the failures are resolved, and the quarantine stage lifted " +
			"its quarantine")
	case !incident.Spec.ResponsePaused && !r.clock.Now().Before(r.expiry(incident)):
		logger.V(2).Info("Decided to delete the Incident: it had no activity for the TTL")
	default:
		return false, nil
	}

	return true, nil
}

// deleteExpired is case 2: it deletes the version of the Incident that the pass read, or else waits for the TTL rule.
// NVSentinel: janitor/pkg/ttl/reconciler.go: Reconciler.Reconcile
func (r *Reconciler) deleteExpired(ctx context.Context, cached *v1alpha1.Incident) (reconcile.Result, error) {
	uid, resourceVersion := cached.UID, cached.ResourceVersion

	err := r.client.Delete(ctx, cached, client.Preconditions{UID: &uid, ResourceVersion: &resourceVersion})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		klog.FromContext(ctx).V(4).Info("Did not delete the Incident: it changed or went after the read", "node",
			cached.Name)

		return reconcile.Result{RequeueAfter: r.ttlWait(cached)}, nil
	}

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to delete the Incident %s: %w", cached.Name, err)
	}

	deletions.Inc()
	klog.FromContext(ctx).V(2).Info("Deleted the Incident", "node", cached.Name, "uid", uid)

	return reconcile.Result{}, nil
}

// expiry returns the time of the TTL rule: the newest transition of a stage condition, or else the creation, plus ttl.
func (r *Reconciler) expiry(incident *v1alpha1.Incident) time.Time {
	last := incident.CreationTimestamp.Time

	for _, condition := range incident.Status.Conditions {
		if condition.LastTransitionTime.After(last) {
			last = condition.LastTransitionTime.Time
		}
	}

	return last.Add(r.ttl)
}

// ttlWait returns the wait until the TTL rule can match, at most maxRequeueInterval, and 0 after the expiry.
// NVSentinel: janitor/pkg/ttl/ttl.go: Process
func (r *Reconciler) ttlWait(incident *v1alpha1.Incident) time.Duration {
	return min(max(r.expiry(incident).Sub(r.clock.Now()), 0), maxRequeueInterval)
}

// nodeUID returns the UID of the Node of the Incident, or "" with no Node: from the cache, and from the API server too.
func (r *Reconciler) nodeUID(ctx context.Context, incident *v1alpha1.Incident) (types.UID, error) {
	name := v1alpha1.NodeName(&incident.Spec)

	uid, err := readUID(ctx, r.client, name, &corev1.Node{})
	if err != nil {
		return "", fmt.Errorf("failed to find the Node in the cache: %w", err)
	}

	if uid != "" && (incident.Spec.NodeMeta == nil || incident.Spec.NodeMeta.UID == uid) {
		return uid, nil
	}

	uid, err = readUID(ctx, r.live, name, nodeMetadata())
	if err != nil {
		return "", fmt.Errorf("failed to confirm the Node with the API server: %w", err)
	}

	return uid, nil
}

// readUID reads the Node with reader into node, and returns the UID of the Node, or "" when the Node does not exist.
// Kubernetes: pkg/controller/podgc/gc_controller.go: PodGCController.checkIfNodeExists
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.nodeUID
func readUID(ctx context.Context, reader client.Reader, name string, node client.Object) (types.UID, error) {
	err := reader.Get(ctx, client.ObjectKey{Name: name}, node)
	if apierrors.IsNotFound(err) {
		return "", nil
	}

	if err != nil {
		return "", fmt.Errorf("failed to read the Node %s: %w", name, err)
	}

	return node.GetUID(), nil
}

// nodeMetadata returns an empty object for a read of the metadata of a Node from the API server.
func nodeMetadata() *metav1.PartialObjectMetadata {
	node := &metav1.PartialObjectMetadata{}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	return node
}
