package controller

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions reports whether the pass goes on: no delete, no pause, Quarantined Succeeded at the generation.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.startPass
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.endOldSession
func checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) bool {
	node := v1alpha1.NodeName(&incident.Spec)

	switch {
	case incident.DeletionTimestamp != nil:
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the Incident is deleted", "node", node)
	case incident.Spec.ResponsePaused:
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the response is paused", "node", node)
	case !stage.Reports(incident, v1alpha1.ConditionQuarantined, v1alpha1.ReasonSucceeded):
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the condition Quarantined is not Succeeded at the "+
			"generation of the Incident", "node", node)
	default:
		return true
	}

	return false
}
