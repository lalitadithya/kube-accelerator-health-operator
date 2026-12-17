package controller

// This file is step 1 of a pass: the preconditions of the drain. A pass that does not meet a prerequisite logs it and
// ends, with no write. A drain in progress then stops, and keeps its section and its condition.

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. The stage drains only while the
// quarantine holds the node, a failure is open, and the cache has the Node (see unmetPrerequisite). The step writes
// nothing. The condition Drained is the state of the drain: a node with no condition has no decision, or a decision
// that step 4 did not start yet. A drain that ended needs no pass. The conditions Quarantined and Drained replace the
// quarantine session and the drain records of the view of node-drainer.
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

	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionDrained) {
	case "", v1alpha1.ReasonInProgress:
		return true, nil
	default:
		return false, nil // the drain ended
	}
}

// unmetPrerequisite returns the prerequisite of a drain that the Incident does not meet, or an empty string. A deleted
// Incident gets no new drain and no eviction: the quarantine stage lifts its quarantine. A drain also stops when the
// quarantine no longer holds the node, or when the failures of the node are resolved. Unlike node-drainer, the stage
// records no cancel: the drain keeps its section and its condition. The pods that left the node do not come back.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.endOldSession
func unmetPrerequisite(incident *v1alpha1.Incident) string {
	switch {
	case incident.DeletionTimestamp != nil:
		return "the Incident is deleted"
	case !meta.IsStatusConditionTrue(incident.Status.Conditions, v1alpha1.ConditionQuarantined):
		return "the quarantine does not hold the node"
	case v1alpha1.IncidentResolved(&incident.Spec):
		return "the failures of the node are resolved"
	default:
		return ""
	}
}
