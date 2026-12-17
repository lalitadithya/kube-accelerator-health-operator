package controller

// This file is step 1 of a pass: the preconditions of the revalidation, and its cancellation. The stage cancels a
// revalidation in progress when the quarantine of the node ends. It records its condition False with the reason
// Cancelled, so the Incident says what stopped and why.

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. The stage acts only while the quarantine
// holds the node, also while its release waits for the validation (Paused). While a failure is open, the stage keeps
// the tests of the failures. After the failures are resolved, it waits until the remediation stage ends or cancels a
// remediation in progress: the record of the remediation stage queues the Incident again. A revalidation that ended is
// final: the stages run only the first step of the recovery ladder yet.
//
// A deleted Incident gets no new test and no new request. The quarantine stage lifts its quarantine, and the end of
// the quarantine cancels a revalidation in progress.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.checkSession
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	conditions := incident.Status.Conditions
	if !v1alpha1.QuarantineHolds(conditions) {
		return false, r.cancelRevalidation(ctx, incident)
	}

	if incident.DeletionTimestamp != nil {
		return false, nil
	}

	if !v1alpha1.IncidentResolved(&incident.Spec) {
		return true, nil
	}

	// A remediation section with no condition Remediated is a decision that the remediation stage did not execute yet.
	// Pending is the reason of such a decision before the format of decisions with no condition.
	switch v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRemediated) {
	case v1alpha1.ReasonPending, v1alpha1.ReasonInProgress:
		return false, nil
	case "":
		if incident.Status.Remediation != nil {
			return false, nil
		}
	}

	switch v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRevalidated) {
	case "", v1alpha1.ReasonCancelled, v1alpha1.ReasonInProgress:
		return true, nil
	default:
		return false, nil // the revalidation ended
	}
}

// cancelRevalidation records Revalidated False with the reason Cancelled when the quarantine of the node ends. The
// revalidation can be in progress, or have a decided request that step 4 did not create yet. It keeps the section. As
// in fault-remediation, the stage does not delete the request, so a test that runs can finish. The resolution of the
// failures never cancels a revalidation, because the revalidation decides the release of the node. The cancel clears
// the generation of the decision, as cancelDrain of the drain stage does: the cancelled decision is then older than
// the cancel.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.endSession
func (r *Reconciler) cancelRevalidation(ctx context.Context, incident *v1alpha1.Incident) error {
	current := incident.Status.Revalidation
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRevalidated)

	running := condition != nil && condition.Reason == v1alpha1.ReasonInProgress
	decided := current != nil && current.Request != "" && (condition == nil ||
		condition.Reason == v1alpha1.ReasonCancelled && current.ObservedGeneration >= condition.ObservedGeneration)

	if !running && !decided {
		return nil
	}

	message := "The revalidation is cancelled: " + stage.QuarantineEnded

	cancelled := current.DeepCopy()
	if cancelled != nil {
		cancelled.ObservedGeneration = 0

		if cancelled.Request != "" {
			message += fmt.Sprintf(". The stage no longer follows the ValidationRequest %s", cancelled.Request)
		}
	}

	return r.store.RecordRevalidation(ctx, incident, cancelled, revalidatedCondition(incident, metav1.ConditionFalse,
		v1alpha1.ReasonCancelled, message))
}
