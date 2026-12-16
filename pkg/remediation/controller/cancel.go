package controller

// This file cancels a remediation in progress when the quarantine of the node ends, or when the failures of the node
// are resolved. The stage records its condition False with the reason Cancelled, so the Incident says what stopped and
// why. It ports endSession of fault-remediation in Kubernetes mode.

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// cancelRemediation records Remediated False with the reason Cancelled for a remediation that is Pending or InProgress,
// and keeps its section. why is the cause. As in fault-remediation, the stage does not delete the request, so a plugin
// that acts on it can finish.
func (r *Reconciler) cancelRemediation(ctx context.Context, incident *v1alpha1.Incident, why string) error {
	remediation := incident.Status.Remediation

	var message string

	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) {
	case v1alpha1.ReasonPending:
		message = "The remediation is cancelled before its RemediationRequest: " + why
	case v1alpha1.ReasonInProgress:
		message = "The remediation is cancelled: " + why
		if remediation != nil {
			message += fmt.Sprintf(". The stage no longer follows the RemediationRequest %s", remediation.Request)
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
