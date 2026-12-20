package controller

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions reports whether the pass goes on: no deletion, and Quarantined Succeeded at the generation.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.startPass
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.endOldSession
func checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) bool {
	if incident.DeletionTimestamp != nil {
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the Incident is deleted", "node", incident.Name)

		return false
	}

	if !stage.Reports(incident, v1alpha1.ConditionQuarantined, v1alpha1.ReasonSucceeded) {
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the condition Quarantined is not Succeeded at the "+
			"generation of the Incident", "node", incident.Name)

		return false
	}

	return true
}
