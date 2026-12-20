package controller

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions is step 1: it reports whether the pass goes on to step 2, and writes nothing.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.startPass
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.drainNode
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	why := unmetPrerequisite(incident)
	if why == "" {
		if _, err := r.informers.GetNode(ctx, incident.Name); err != nil {
			why = "the cache has no Node of the Incident: " + err.Error()
		}
	}

	if why != "" {
		klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node", incident.Name,
			"why", why)

		return false, nil
	}

	return true, nil
}

// unmetPrerequisite returns the prerequisite of a pass that the Incident does not meet, or an empty string.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.endOldSession
func unmetPrerequisite(incident *v1alpha1.Incident) string {
	switch {
	case incident.DeletionTimestamp != nil:
		return "the Incident is deleted"
	case !stage.CaughtUp(incident, v1alpha1.ConditionQuarantined):
		return "the condition Quarantined does not have the generation of the Incident"
	case !v1alpha1.QuarantineHolds(incident.Status.Conditions):
		return "the quarantine does not hold the node"
	default:
		return ""
	}
}
