package controller

// This file is step 1 of a pass: the preconditions of the remediation, and its cancellation. The stage cancels a
// remediation in progress when the quarantine of the node ends, or when the failures of the node are resolved. It
// records its condition False with the reason Cancelled, so the Incident says what stopped and why. It ports
// endSession of fault-remediation in Kubernetes mode.

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// failuresResolved says why the stage cancels a remediation when the failures of the node are resolved.
const failuresResolved = "the failures of the node are resolved"

// checkPreconditions reports whether the pass goes on to step 2. The stage acts only while the quarantine holds the
// node, also while its release waits for the validation (Paused). The remediation needs a drain that succeeded (safety
// rule "Remediation only after a drain").
//
// A deleted Incident gets no new decision and no new request. The quarantine stage lifts its quarantine, and the end
// of the quarantine cancels a remediation in progress.
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	conditions := incident.Status.Conditions
	if !v1alpha1.QuarantineHolds(conditions) {
		return false, r.cancelRemediation(ctx, incident, stage.QuarantineEnded)
	}

	if incident.DeletionTimestamp != nil {
		return false, nil
	}

	if v1alpha1.IncidentResolved(&incident.Spec) {
		return r.afterResolution(ctx, incident)
	}

	// The drain stage writes the Incident at the end of the drain, and so queues the node again.
	return v1alpha1.ConditionReason(conditions, v1alpha1.ConditionDrained) == v1alpha1.ReasonSucceeded, nil
}

// afterResolution checks a node whose failures are resolved. It cancels a Pending remediation, and a remediation whose
// request is in progress or gone (endSession of fault-remediation). A remediation whose request ended goes on: step 4
// records its outcome. After the end of the remediation, the pass does nothing more.
func (r *Reconciler) afterResolution(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	remediation := incident.Status.Remediation

	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) {
	case v1alpha1.ReasonPending:
		return false, r.cancelRemediation(ctx, incident, failuresResolved)
	case v1alpha1.ReasonInProgress:
		if remediation == nil {
			return false, r.cancelRemediation(ctx, incident, failuresResolved)
		}

		state, _, err := r.requests.GetCRState(ctx, remediation.Request)
		if err != nil {
			return false, err
		}

		if state == requests.CRStateInProgress || state == requests.CRStateNotFound {
			return false, r.cancelRemediation(ctx, incident, failuresResolved)
		}

		return true, nil
	default:
		return false, nil // the remediation ended
	}
}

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
