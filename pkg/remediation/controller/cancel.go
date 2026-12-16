package controller

// This file cancels a remediation in progress when the quarantine of the node ends, or when the failures of the node
// are resolved. The stage records its condition False with the reason Cancelled, so the Incident says what stopped and
// why. When someone deleted the Node, the stage also deletes its request, as the garbage collector of NVSentinel
// deletes the requests that a Node owns. It ports endSession of fault-remediation in Kubernetes mode.

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
)

// endWithQuarantine cancels the remediation in progress when the quarantine of the node ends. When someone deleted the
// Node, the stage first deletes its request: a new Node with the same name must not get its action. The quarantine
// stage waits for this record (requestsInFlight).
func (r *Reconciler) endWithQuarantine(ctx context.Context, incident *v1alpha1.Incident) error {
	why := v1alpha1.QuarantineEnd(incident.Status.Conditions)

	var deleted bool

	if v1alpha1.NodeDeleted(incident.Status.Conditions) {
		var err error
		if deleted, err = r.deleteRequest(ctx, incident); err != nil {
			return err
		}
	}

	return r.cancelRemediation(ctx, incident, why, deleted)
}

// deleteRequest deletes the RemediationRequest of the Incident. It reports whether the request is gone: the pass
// deleted it, or an earlier pass did. So each pass of the Incident records the same message.
func (r *Reconciler) deleteRequest(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	name := requests.Name(incident.Name)

	deleted, gone, err := r.requests.Delete(ctx, incident, name)
	if err != nil {
		return false, err
	}

	if deleted {
		klog.FromContext(ctx).Info("Deleted the RemediationRequest of a deleted Node", "node", incident.Name,
			"request", name)
	}

	return gone, nil
}

// cancelRemediation records Remediated False with the reason Cancelled for a remediation that is Pending or InProgress,
// and keeps its section. why is the cause, and deleted reports whether the stage deleted the request. The stage deletes
// the request only for a deleted Node: as in fault-remediation, a plugin that acts on it can finish.
func (r *Reconciler) cancelRemediation(ctx context.Context, incident *v1alpha1.Incident, why string,
	deleted bool) error {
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
		return nil
	}

	if err := r.store.RecordRemediation(ctx, incident, remediation, remediatedCondition(incident, metav1.ConditionFalse,
		v1alpha1.ReasonCancelled, message)); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Cancelled the remediation", "node", incident.Name, "message", message)

	return nil
}
