package controller

// This file cancels a revalidation in progress when the quarantine of the node ends. The stage records its condition
// False with the reason Cancelled, so the Incident says what stopped and why. When someone deleted the Node, the stage
// also deletes its request, as the garbage collector of NVSentinel deletes the requests that a Node owns. It ports
// endSession of fault-remediation in Kubernetes mode.

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
)

// endWithQuarantine cancels the revalidation in progress when the quarantine of the node ends for any reason. When
// someone deleted the Node, the stage first deletes its request: a new Node with the same name must not get its tests.
// The quarantine stage waits for this record (requestsInFlight).
func (r *Reconciler) endWithQuarantine(ctx context.Context, incident *v1alpha1.Incident) error {
	why := v1alpha1.QuarantineEnd(incident.Status.Conditions)

	var deleted bool

	if v1alpha1.NodeDeleted(incident.Status.Conditions) {
		var err error
		if deleted, err = r.deleteRequest(ctx, incident); err != nil {
			return err
		}
	}

	return r.cancelRevalidation(ctx, incident, why, deleted)
}

// deleteRequest deletes the ValidationRequest of the Incident. It reports whether the request is gone: the pass
// deleted it, or an earlier pass did. So each pass of the Incident records the same message.
func (r *Reconciler) deleteRequest(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	name := requests.Name(incident.Name)

	deleted, gone, err := r.validations.Delete(ctx, incident, name)
	if err != nil {
		return false, err
	}

	if deleted {
		klog.FromContext(ctx).Info("Deleted the ValidationRequest of a deleted Node", "node", incident.Name,
			"request", name)
	}

	return gone, nil
}

// cancelRevalidation records Revalidated False with the reason Cancelled for a revalidation in progress, and keeps its
// section. why is the cause, and deleted reports whether the stage deleted the request. The resolution of the failures
// never cancels a revalidation, because the revalidation decides the release of the node.
func (r *Reconciler) cancelRevalidation(ctx context.Context, incident *v1alpha1.Incident, why string,
	deleted bool) error {
	if v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRevalidated) != v1alpha1.ReasonInProgress {
		return nil
	}

	current := incident.Status.Revalidation

	message := "The revalidation is cancelled: " + why
	if current != nil && current.Request != "" {
		message += fmt.Sprintf(". The stage no longer follows the ValidationRequest %s", current.Request)
		if deleted {
			message += ", and deleted it"
		}
	}

	if err := r.store.RecordRevalidation(ctx, incident, current, revalidatedCondition(incident,
		metav1.ConditionFalse, v1alpha1.ReasonCancelled, message)); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Cancelled the revalidation", "node", incident.Name, "message", message)

	return nil
}
