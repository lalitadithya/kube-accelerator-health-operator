package controller

// This file is the end of the remediation and of the revalidation of a node when the session of its quarantine ends
// while they are in progress (endSession of fault-remediation in Kubernetes mode): someone else ended the quarantine,
// or the quarantine stage released the node. A remediation in progress also ends when the failures of the node are
// resolved. The stage stops, and records its condition False with the reason Cancelled, so that the Incident says which
// operation stopped, and why.

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// cancelInProgress records the end of the remediation or of the revalidation that is in progress when the quarantine
// of the node ends, with the reason Cancelled (endSession of fault-remediation). A remediation and a revalidation are
// never in progress together, so the pass writes at most once.
func (r *Reconciler) cancelInProgress(ctx context.Context, incident *v1alpha1.Incident) error {
	why := v1alpha1.QuarantineEnd(incident.Status.Conditions)

	if cancelled, err := r.cancelRemediation(ctx, incident, why); cancelled || err != nil {
		return err
	}

	return r.cancelRevalidation(ctx, incident, why)
}

// cancelRemediation records the end of a remediation that is Pending or InProgress: the condition Remediated False with
// the reason Cancelled, and the remediation section as it is. why says why it stops. A Pending remediation creates no
// RemediationRequest, and the stage no longer follows the RemediationRequest of a remediation in progress. The stage
// does not delete the request, as fault-remediation does not delete its maintenance CR, so a plugin that acts on it is
// not stopped. It reports whether the remediation was in progress.
func (r *Reconciler) cancelRemediation(ctx context.Context, incident *v1alpha1.Incident, why string) (bool, error) {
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
		return false, nil
	}

	if err := r.recordRemediation(ctx, incident, remediation, remediatedCondition(incident, metav1.ConditionFalse,
		v1alpha1.ReasonCancelled, message)); err != nil {
		return true, err
	}

	klog.FromContext(ctx).V(2).Info("Cancelled the remediation", "node", incident.Name, "message", message)

	return true, nil
}

// cancelRevalidation records the end of a revalidation in progress: the condition Revalidated False with the reason
// Cancelled, and the revalidation section as it is. why says why it stops. The stage no longer follows the
// ValidationRequest, and does not delete it. The resolution of the failures does not cancel a revalidation: the
// revalidation decides the release of the node.
func (r *Reconciler) cancelRevalidation(ctx context.Context, incident *v1alpha1.Incident, why string) error {
	if v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRevalidated) != v1alpha1.ReasonInProgress {
		return nil
	}

	revalidation := incident.Status.Revalidation

	message := "The revalidation is cancelled: " + why
	if revalidation != nil {
		message += fmt.Sprintf(". The stage no longer follows the ValidationRequest %s", revalidation.Request)
	}

	if err := r.recordRevalidation(ctx, incident, revalidation, revalidatedCondition(incident,
		metav1.ConditionFalse, v1alpha1.ReasonCancelled, message)); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Cancelled the revalidation", "node", incident.Name, "message", message)

	return nil
}
