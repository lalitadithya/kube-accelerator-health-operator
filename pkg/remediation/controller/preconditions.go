package controller

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions is step 1: it reports whether the pass goes on, after the drain of the generation.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.checkSession
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.hasWork
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	var why string

	switch {
	case incident.DeletionTimestamp != nil:
		why = "the Incident is deleted"
	case !stage.CaughtUp(incident, v1alpha1.ConditionDrained):
		why = "the condition Drained does not have the generation of the Incident"
	case !drainDone(incident):
		why = "the drain is not done: the condition Drained is not Succeeded or Skipped"
	default:
		return true, nil
	}

	klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node", incident.Name, "why", why)

	return false, nil
}
