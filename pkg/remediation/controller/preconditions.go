package controller

import (
	"context"

	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions reports if the reconcile goes on, with no delete and no pause, and if new work may start.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.checkSession
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.hasWork
func checkPreconditions(ctx context.Context, incident *incidentv1alpha1.Incident) (goOn, newWork bool) {
	logger := klog.FromContext(ctx)
	remediatedReason := incidentv1alpha1.ConditionReason(incident.Status.Conditions, conditionType)
	remediationRuns := remediatedReason == incidentv1alpha1.ReasonStarted ||
		remediatedReason == incidentv1alpha1.ReasonInProgress

	switch {
	case incident.DeletionTimestamp != nil:
		logger.V(2).Info("Skipped the reconcile: the Incident is deleted", "node", incident.Spec.NodeMeta.Name)

		return false, false
	case incident.Spec.ResponsePaused:
		logger.V(2).Info("Skipped the reconcile: the response is paused", "node", incident.Spec.NodeMeta.Name)

		return false, false
	case stage.Reports(incident, incidentv1alpha1.ConditionLogCollected, incidentv1alpha1.ReasonSucceeded):
		return true, true
	case remediationRuns:
		logger.V(2).Info("No new work: the log collection of the generation is not done",
			"node", incident.Spec.NodeMeta.Name)

		return true, false
	default:
		logger.V(2).Info("Skipped the reconcile: the condition LogCollected is not Succeeded at the generation of the "+
			"Incident, and no remediation is in progress",
			"node", incident.Spec.NodeMeta.Name)

		return false, false
	}
}
