package controller

import (
	"context"

	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions reports whether the pass goes on, with no delete and no pause, and whether new work may start.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.checkSession
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.hasWork
func checkPreconditions(ctx context.Context, incident *incidentv1alpha1.Incident) (goOn, newWork bool) {
	logger := klog.FromContext(ctx)

	switch {
	case incident.DeletionTimestamp != nil:
		logger.V(2).Info("Skipped the pass: the Incident is deleted", "node", incidentv1alpha1.NodeName(&incident.Spec))

		return false, false
	case incident.Spec.ResponsePaused:
		logger.V(2).Info("Skipped the pass: the response is paused", "node", incidentv1alpha1.NodeName(&incident.Spec))

		return false, false
	case stage.Reports(incident, incidentv1alpha1.ConditionLogCollected, incidentv1alpha1.ReasonSucceeded):
		return true, true
	case incidentv1alpha1.ConditionReason(incident.Status.Conditions, conditionType) == reasonRunning:
		logger.V(2).Info("No new work: the log collection of the generation is not done",
			"node", incidentv1alpha1.NodeName(&incident.Spec))

		return true, false
	default:
		logger.V(2).Info("Skipped the pass: the condition LogCollected is not Succeeded at the generation of the "+
			"Incident, and no remediation is in progress",
			"node", incidentv1alpha1.NodeName(&incident.Spec))

		return false, false
	}
}
