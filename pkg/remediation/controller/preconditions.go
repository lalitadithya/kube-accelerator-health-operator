package controller

// This file is step 1 of a pass: the preconditions of the remediation. A pass that does not meet a prerequisite logs it
// and ends, with no write.

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. The step writes nothing. The stage acts
// only when the drain is done for the generation of the Incident: the condition Drained has the generation, and the
// reason Succeeded or Skipped (safety rule "Remediation only after a drain"). Else the stage writes nothing. The stage
// trusts the drain that the condition reports, and reads no drain section. The record of the condition Drained queues
// the next pass.
//
// A deleted Incident gets no new decision and no new request. The quarantine stage lifts its quarantine. As in
// fault-remediation, the stage deletes no request, so a plugin that acts on it can finish.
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
