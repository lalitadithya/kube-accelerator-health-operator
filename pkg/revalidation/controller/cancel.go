package controller

// This file cancels a revalidation in progress when the quarantine of the node ends. The stage records its condition
// False with the reason Cancelled, so the Incident says what stopped and why. It ports endSession of fault-remediation
// in Kubernetes mode.

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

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
