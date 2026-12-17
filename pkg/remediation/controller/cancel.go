package controller

// This file is step 1 of a pass: the preconditions of the remediation, and its cancellation. The stage cancels a
// remediation in progress when the quarantine of the node ends, or when the failures of the node are resolved. It
// records its condition False with the reason Cancelled, so the Incident says what stopped and why.

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// failuresResolved says why the stage cancels a remediation when the failures of the node are resolved.
const failuresResolved = "the failures of the node are resolved"

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. The stage acts only while the
// quarantine holds the node, also while its release waits for the validation (Paused). The remediation needs a drain
// that succeeded (safety rule "Remediation only after a drain").
//
// A deleted Incident gets no new decision and no new request. The quarantine stage lifts its quarantine, and the end
// of the quarantine cancels a remediation in progress.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.checkSession
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.hasWork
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

// afterResolution checks a node whose failures are resolved. It cancels a decision that step 4 did not execute yet, and
// a remediation whose request is in progress or gone. A remediation whose request ended goes on: step 4 records its
// outcome. After the end of the remediation, the pass does nothing more.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.endSession
func (r *Reconciler) afterResolution(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	remediation := incident.Status.Remediation

	switch {
	case decidedNotStarted(incident):
		return false, r.cancelRemediation(ctx, incident, failuresResolved)
	case v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) ==
		v1alpha1.ReasonInProgress:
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

// cancelRemediation records Remediated False with the reason Cancelled, and keeps the section. The remediation can be
// in progress, or decided and not started yet. why is the cause. As in fault-remediation, the stage does not delete the
// request, so a plugin that acts on it can finish. The cancel clears the generation of the decision, as cancelDrain
// of the drain stage does: the cancelled decision is then older than the cancel.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.endSession
func (r *Reconciler) cancelRemediation(ctx context.Context, incident *v1alpha1.Incident, why string) error {
	remediation := incident.Status.Remediation.DeepCopy()

	var message string

	switch {
	case decidedNotStarted(incident):
		message = "The remediation is cancelled before its RemediationRequest: " + why
	case v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) ==
		v1alpha1.ReasonInProgress:
		message = "The remediation is cancelled: " + why
		if remediation != nil {
			message += fmt.Sprintf(". The stage no longer follows the RemediationRequest %s", remediation.Request)
		}
	default:
		return nil
	}

	if remediation != nil {
		remediation.ObservedGeneration = 0
	}

	return r.store.RecordRemediation(ctx, incident, remediation, remediatedCondition(incident, metav1.ConditionFalse,
		v1alpha1.ReasonCancelled, message))
}
