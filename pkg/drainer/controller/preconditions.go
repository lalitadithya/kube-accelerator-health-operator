package controller

// This file is step 1 of a pass: the preconditions of the drain. A pass that does not meet a prerequisite logs it and
// ends, with no write.

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. The stage acts only when the quarantine
// holds the node for the generation of the Incident, and the cache has the Node (see unmetPrerequisite). The step
// writes nothing. The condition Quarantined replaces the quarantine session of the view of node-drainer: the stage
// trusts it, and reads no quarantine section and no Node to check it.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.startPass
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.drainNode
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	why := unmetPrerequisite(incident)
	if why == "" {
		// The Node watch queues the Incident again when the cache gets the Node.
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

// unmetPrerequisite returns the prerequisite of a pass that the Incident does not meet, or an empty string. A deleted
// Incident gets no new drain and no eviction: the quarantine stage lifts its quarantine. The stage also waits until the
// quarantine stage decided on the current spec, and acts only while the quarantine holds the node: Quarantined is
// Succeeded, or Paused until the validation. Else the stage writes nothing. The record of the condition Quarantined
// with the generation of the Incident queues the next pass. Unlike node-drainer, the stage records no cancel: a drain
// that stops keeps its section.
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
