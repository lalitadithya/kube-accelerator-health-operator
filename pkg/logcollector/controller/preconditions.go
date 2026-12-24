package controller

import (
	"context"

	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions reports whether the pass goes on: no delete, no pause, Drained Succeeded at the generation.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: FaultRemediationReconciler.runLogCollectorAndRemediate
func checkPreconditions(ctx context.Context, incident *incidentv1alpha1.Incident) bool {
	logger := klog.FromContext(ctx)
	nodeName := incidentv1alpha1.NodeName(&incident.Spec)

	switch {
	case incident.DeletionTimestamp != nil:
		logger.V(2).Info("Skipped the pass: the Incident is deleted", "node", nodeName)
	case incident.Spec.ResponsePaused:
		logger.V(2).Info("Skipped the pass: the response is paused", "node", nodeName)
	case !stage.Reports(incident, incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonSucceeded):
		logger.V(2).Info("Skipped the pass: the condition Drained is not Succeeded at the generation of the Incident",
			"node", nodeName)
	default:
		return true
	}

	return false
}
