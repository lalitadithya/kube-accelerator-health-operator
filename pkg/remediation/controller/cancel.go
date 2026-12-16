package controller

// This file cancels a remediation or a revalidation in progress when the quarantine of the node ends. A remediation in
// progress also stops when the failures of the node are resolved. The stage records its condition False with the
// reason Cancelled, so the Incident says what stopped and why. When someone deleted the Node, the stage also deletes
// its requests, as the garbage collector of NVSentinel deletes the requests that a Node owns. It ports endSession of
// fault-remediation in Kubernetes mode.

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/revalidation"
)

// endWithQuarantine cancels the remediation or the revalidation in progress when the quarantine of the node ends. The
// two are never in progress together, because a revalidation starts after the remediation ended, so the pass writes at
// most once. When someone deleted the Node, the stage first deletes its requests: a new Node with the same name must
// not get their actions or their tests. The quarantine stage waits for this record (requestsInFlight).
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
// earlier pass did. So each pass of the Incident records the same message.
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

// cancelRemediation records Remediated False with the reason Cancelled for a remediation that is Pending or InProgress,
// and keeps its section. why is the cause, and deleted reports whether the stage deleted the request. The stage deletes
// the request only for a deleted Node: as in fault-remediation, a plugin that acts on it can finish. It reports whether
// a remediation was Pending or InProgress.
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

// cancelRevalidation records Revalidated False with the reason Cancelled for a revalidation in progress, and keeps its
// section. why and deleted are as in cancelRemediation. The resolution of the failures never cancels a revalidation,
// because the revalidation decides the release of the node.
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
