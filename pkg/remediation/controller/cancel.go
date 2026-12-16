package controller

// This file is the end of the remediation and of the revalidation of a node when the session of its quarantine ends
// while they are in progress (endSession of fault-remediation in Kubernetes mode): someone else ended the quarantine,
// the Node of the quarantine was deleted, or the quarantine stage released the node. A remediation in progress also
// ends when the failures of the node are resolved. The stage stops, and records its condition False with the reason
// Cancelled, so that the Incident says which operation stopped, and why. When the Node was deleted, the stage also
// deletes its requests, as the garbage collector deletes the requests that a Node owns in NVSentinel.

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/revalidation"
)

// endWithQuarantine records the end of the remediation or of the revalidation that is in progress when the quarantine
// of the node ends, with the reason Cancelled (endSession of fault-remediation). A remediation in progress and a
// revalidation in progress are never together, because the revalidation starts after the resolution ended the
// remediation, so the pass writes at most once. When the Node of the quarantine was deleted, the stage first deletes
// its RemediationRequest and its ValidationRequest: a new Node with the name of the node must not get their actions or
// their tests. The quarantine stage waits for the record of the end before it ends the quarantine.
func (r *Reconciler) endWithQuarantine(ctx context.Context, incident *v1alpha1.Incident) error {
	why := v1alpha1.QuarantineEnd(incident.Status.Conditions)

	var deleted deletedRequests

	if v1alpha1.NodeDeleted(incident.Status.Conditions) {
		var err error
		if deleted, err = r.deleteRequests(ctx, incident); err != nil {
			return err
		}
	}

	if cancelled, err := r.cancelRemediation(ctx, incident, why, deleted.remediation); cancelled || err != nil {
		return err
	}

	return r.cancelRevalidation(ctx, incident, why, deleted.validation)
}

// deletedRequests reports which requests of the Incident are gone after deleteRequests: the pass deleted them, or an
// earlier pass did. Each pass of the same Incident then records the same message.
type deletedRequests struct {
	remediation, validation bool
}

// deleteRequests deletes the RemediationRequest and the ValidationRequest of the Incident.
func (r *Reconciler) deleteRequests(ctx context.Context, incident *v1alpha1.Incident) (deletedRequests, error) {
	logger := klog.FromContext(ctx)

	var gone deletedRequests

	name := requests.Name(incident.Name)

	deleted, removed, err := r.requests.Delete(ctx, incident, name)
	if err != nil {
		return gone, err
	}

	gone.remediation = removed

	if deleted {
		logger.Info("Deleted the RemediationRequest of a deleted Node", "node", incident.Name, "request", name)
	}

	name = revalidation.Name(incident.Name)

	if deleted, removed, err = r.validations.Delete(ctx, incident, name); err != nil {
		return gone, err
	}

	gone.validation = removed

	if deleted {
		logger.Info("Deleted the ValidationRequest of a deleted Node", "node", incident.Name, "request", name)
	}

	return gone, nil
}

// cancelRemediation records the end of a remediation that is Pending or InProgress: the condition Remediated False with
// the reason Cancelled, and the remediation section as it is. why says why it stops, and deleted whether the stage
// deleted the RemediationRequest after the deletion of the Node. A Pending remediation creates no RemediationRequest,
// and the stage no longer follows the RemediationRequest of a remediation in progress. The stage deletes the request
// only after the deletion of the Node, as fault-remediation does not delete its maintenance CR, so a plugin that acts
// on it is not stopped. It reports whether the remediation was in progress.
func (r *Reconciler) cancelRemediation(ctx context.Context, incident *v1alpha1.Incident, why string,
	deleted bool) (bool, error) {
	remediation := incident.Status.Remediation

	var message string

	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) {
	case v1alpha1.ReasonPending:
		message = "The remediation is cancelled before its RemediationRequest: " + why
	case v1alpha1.ReasonInProgress:
		message = "The remediation is cancelled: " + why
		if remediation != nil {
			message += fmt.Sprintf(". The stage no longer follows the RemediationRequest %s", remediation.Request)
			if deleted {
				message += ", and deleted it"
			}
		}
	default:
		return false, nil
	}

	if err := r.store.RecordRemediation(ctx, incident, remediation, remediatedCondition(incident, metav1.ConditionFalse,
		v1alpha1.ReasonCancelled, message)); err != nil {
		return true, err
	}

	klog.FromContext(ctx).V(2).Info("Cancelled the remediation", "node", incident.Name, "message", message)

	return true, nil
}

// cancelRevalidation records the end of a revalidation in progress: the condition Revalidated False with the reason
// Cancelled, and the revalidation section as it is. why says why it stops, and deleted whether the stage deleted the
// ValidationRequest after the deletion of the Node. The stage no longer follows the ValidationRequest, and deletes it
// only after the deletion of the Node. The resolution of the failures does not cancel a revalidation: the revalidation
// decides the release of the node.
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
