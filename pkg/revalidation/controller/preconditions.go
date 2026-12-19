package controller

// This file is step 1 of a pass: the preconditions of the revalidation. A pass that does not meet a prerequisite logs
// it and ends, with no write.

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. The step writes nothing. The stage acts
// only after the resolution of the failures, when the remediation is done for the generation of the Incident: the
// condition Remediated has the generation, and the reason Succeeded, Skipped or Failed. Else the stage writes nothing:
// it waits while the RemediationRequest runs. The stage trusts the remediation and the drain that the condition
// reports, and reads no section of another stage. The record of the condition Remediated queues the next pass.
//
// A deleted Incident gets no new test and no new request. The quarantine stage lifts its quarantine. As in
// fault-remediation, the stage deletes no request, so a test that runs can finish.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.checkSession
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	var why string

	switch {
	case incident.DeletionTimestamp != nil:
		why = "the Incident is deleted"
	case !v1alpha1.IncidentResolved(&incident.Spec):
		why = "a failure is open: the stage decides after the resolution"
	case !stage.CaughtUp(incident, v1alpha1.ConditionRemediated):
		why = "the condition Remediated does not have the generation of the Incident"
	case !remediationDone(incident):
		why = "the remediation is not done: the condition Remediated is not Succeeded, Skipped or Failed"
	default:
		return true, nil
	}

	klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node", incident.Name, "why", why)

	return false, nil
}
