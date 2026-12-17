package controller

// This file is step 1 of a pass: the preconditions of the remediation. A pass that does not meet a prerequisite logs it
// and ends, with no write. A remediation in progress then keeps its section and its condition.

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. The step writes nothing. The stage acts
// only while the quarantine holds the node, also while its release waits for the validation (Paused). The remediation
// needs a drain that succeeded (safety rule "Remediation only after a drain").
//
// After the resolution of the failures, the stage decides nothing new. A pass goes on only for a remediation that did
// not end: step 4 records the end of its RemediationRequest, or Stopped for a decision with no request yet or a request
// that is gone. The revalidation stage waits for that end. As in fault-remediation, the stage deletes no request, so a
// plugin that acts on it can finish.
//
// A deleted Incident gets no new decision and no new request. The quarantine stage lifts its quarantine.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.checkSession
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.hasWork
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	conditions := incident.Status.Conditions

	var why string

	switch {
	case !v1alpha1.QuarantineHolds(conditions):
		why = "the quarantine does not hold the node"
	case incident.DeletionTimestamp != nil:
		why = "the Incident is deleted"
	case v1alpha1.IncidentResolved(&incident.Spec):
		return decidedNotStarted(incident) ||
			v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRemediated) == v1alpha1.ReasonInProgress, nil
	case v1alpha1.ConditionReason(conditions, v1alpha1.ConditionDrained) != v1alpha1.ReasonSucceeded:
		// The drain stage writes the Incident at the end of the drain, and so queues the node again.
		why = "the drain of the node did not succeed"
	default:
		return true, nil
	}

	klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node", incident.Name, "why", why)

	return false, nil
}
