package controller

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions is step 1: it reports whether the pass goes on, after the remediation of the generation.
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
