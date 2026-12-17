package controller

// This file is step 1 of a pass: the preconditions of the revalidation, and its cancellation. The stage cancels a
// revalidation in progress when the quarantine of the node ends. It records its condition False with the reason
// Cancelled, so the Incident says what stopped and why. It ports endSession of fault-remediation in Kubernetes mode.

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions reports whether the pass goes on to step 2. The stage acts only while the quarantine holds the
// node, also while its release waits for the validation (Paused). While a failure is open, the stage keeps the tests
// of the failures. After the failures are resolved, it waits until the remediation stage ends or cancels a remediation
// in progress: the record of the remediation stage queues the Incident again. A revalidation that ended is final: the
// stages run only the first step of the recovery ladder yet.
//
// A deleted Incident gets no new test and no new request. The quarantine stage lifts its quarantine, and the end of
// the quarantine cancels a revalidation in progress.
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

	switch v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRemediated) {
	case v1alpha1.ReasonPending, v1alpha1.ReasonInProgress:
		return false, nil
	}

	switch v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRevalidated) {
	case "", v1alpha1.ReasonCancelled, v1alpha1.ReasonInProgress:
		return true, nil
	default:
		return false, nil // the revalidation ended
	}
}

// cancelRevalidation records Revalidated False with the reason Cancelled for a revalidation in progress when the
// quarantine of the node ends, and keeps its section. As in fault-remediation, the stage does not delete the request,
// so a test that runs can finish. The resolution of the failures never cancels a revalidation, because the revalidation
// decides the release of the node.
func (r *Reconciler) cancelRevalidation(ctx context.Context, incident *v1alpha1.Incident) error {
	if v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRevalidated) != v1alpha1.ReasonInProgress {
		return nil
	}

	current := incident.Status.Revalidation

	message := "The revalidation is cancelled: " + stage.QuarantineEnded
	if current != nil && current.Request != "" {
		message += fmt.Sprintf(". The stage no longer follows the ValidationRequest %s", current.Request)
	}

	if err := r.store.RecordRevalidation(ctx, incident, current, revalidatedCondition(incident,
		metav1.ConditionFalse, v1alpha1.ReasonCancelled, message)); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Cancelled the revalidation", "node", incident.Name, "message", message)

	return nil
}
