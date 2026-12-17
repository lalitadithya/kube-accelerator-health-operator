package controller

// This file is step 1 of a pass: the preconditions of the revalidation. A pass that does not meet a prerequisite logs
// it and ends, with no write. A revalidation in progress then keeps its section and its condition.

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. The step writes nothing. The stage acts
// only while the quarantine holds the node, also while its release waits for the validation (Paused). While a failure
// is open, the stage keeps the tests of the failures. After the failures are resolved, it waits until the remediation
// stage ends its remediation: the record of the remediation stage queues the Incident again. A revalidation that ended
// is final: the stages run only the first step of the recovery ladder yet.
//
// A deleted Incident gets no new test and no new request. The quarantine stage lifts its quarantine. As in
// fault-remediation, the stage deletes no request, so a test that runs can finish.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.checkSession
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	conditions := incident.Status.Conditions
	remediated := v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRemediated)

	var why string

	switch {
	case !v1alpha1.QuarantineHolds(conditions):
		why = "the quarantine does not hold the node"
	case incident.DeletionTimestamp != nil:
		why = "the Incident is deleted"
	case !v1alpha1.IncidentResolved(&incident.Spec):
		return true, nil
	case remediated == v1alpha1.ReasonPending || remediated == v1alpha1.ReasonInProgress,
		remediated == "" && incident.Status.Remediation != nil:
		// A remediation section with no condition Remediated is a decision that the remediation stage did not execute
		// yet. Pending is the reason of such a decision before the format of decisions with no condition.
		why = "the remediation of the node did not end"
	default:
		switch v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRevalidated) {
		case "", v1alpha1.ReasonInProgress:
			return true, nil
		default:
			return false, nil // the revalidation ended
		}
	}

	klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node", incident.Name, "why", why)

	return false, nil
}
