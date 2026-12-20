package controller

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions reports whether the pass goes on, and whether new work may start: Drained Succeeded at generation.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.checkSession
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.hasWork
func checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (goOn, newWork bool) {
	logger := klog.FromContext(ctx)

	switch {
	case incident.DeletionTimestamp != nil:
		logger.V(2).Info("Skipped the pass: the Incident is deleted", "node", incident.Name)

		return false, false
	case stage.Reports(incident, v1alpha1.ConditionDrained, v1alpha1.ReasonSucceeded):
		return true, true
	case v1alpha1.ConditionReason(incident.Status.Conditions, conditionType) == reasonRunning:
		logger.V(2).Info("No new work: the drain of the generation is not done", "node", incident.Name)

		return true, false
	default:
		logger.V(2).Info("Skipped the pass: the condition Drained is not Succeeded at the generation of the "+
			"Incident, and no remediation is in progress", "node", incident.Name)

		return false, false
	}
}
