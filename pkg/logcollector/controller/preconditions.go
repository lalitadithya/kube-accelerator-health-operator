package controller

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions reports whether the pass goes on: no delete, no pause, Drained Succeeded at the generation.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: FaultRemediationReconciler.runLogCollectorAndRemediate
func checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) bool {
	node := v1alpha1.NodeName(&incident.Spec)

	switch {
	case incident.DeletionTimestamp != nil:
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the Incident is deleted", "node", node)
	case incident.Spec.ResponsePaused:
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the response is paused", "node", node)
	case !stage.Reports(incident, v1alpha1.ConditionDrained, v1alpha1.ReasonSucceeded):
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the condition Drained is not Succeeded at the "+
			"generation of the Incident", "node", node)
	default:
		return true
	}

	return false
}
