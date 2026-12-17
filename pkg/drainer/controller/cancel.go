package controller

// This file is step 1 of a pass: the preconditions of the drain, and its cancellation. The stage cancels a drain in
// progress when the quarantine of the node ends, or when the failures of the node are resolved. It records its
// condition False with the reason Cancelled, so the Incident says what stopped and why.

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. The stage drains only while the
// quarantine holds the node, and the cache has the Node. The condition Drained is the state of the drain: a node with
// no condition has no decision. A drain that ended needs no pass. The conditions Quarantined and Drained replace the
// quarantine session and the drain records of the view of node-drainer.
//
// A deleted Incident gets no new drain and no eviction. The quarantine stage lifts its quarantine, and the end of the
// quarantine cancels a drain in progress.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.startPass
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.drainNode
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	conditions := incident.Status.Conditions
	drained := v1alpha1.ConditionReason(conditions, v1alpha1.ConditionDrained)
	resolved := v1alpha1.IncidentResolved(&incident.Spec)

	if cancelled, err := r.cancelIfSessionEnded(ctx, incident, resolved); cancelled {
		return false, err
	}

	if incident.DeletionTimestamp != nil || !meta.IsStatusConditionTrue(conditions, v1alpha1.ConditionQuarantined) {
		return false, nil
	}

	// The Node watch queues the Incident again when the cache gets the Node.
	if _, err := r.informers.GetNode(ctx, incident.Name); err != nil {
		klog.FromContext(ctx).V(4).Info("The Incident has no Node in the cache", "error", err)

		return false, nil
	}

	switch drained {
	case "", v1alpha1.ReasonCancelled:
		// A resolved Incident needs no drain. The pass decides a cancelled drain again when a failure is open.
		return !resolved, nil
	case v1alpha1.ReasonInProgress:
		return true, nil
	default:
		return false, nil // the drain ended
	}
}

// cancelIfSessionEnded is the session check. It cancels a drain when the Incident has no open failure, or when the
// quarantine no longer holds the node. The drain can be in progress, or decided and not started yet. It returns true
// when it cancels the drain. Unlike node-drainer, the cancel keeps the drain section, and does not reset it.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.endOldSession
func (r *Reconciler) cancelIfSessionEnded(ctx context.Context, incident *v1alpha1.Incident, resolved bool) (bool,
	error) {
	drain := incident.Status.Drain
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionDrained)

	// A decided drain has a section, and no condition or a cancel that is older than the decision.
	running := condition != nil && condition.Reason == v1alpha1.ReasonInProgress
	decided := drain != nil && (condition == nil ||
		condition.Reason == v1alpha1.ReasonCancelled && drain.ObservedGeneration >= condition.ObservedGeneration)

	switch {
	case !running && !decided:
		return false, nil
	case resolved:
		return true, r.cancelDrain(ctx, incident, "the failures of the node are resolved")
	case !v1alpha1.QuarantineHolds(incident.Status.Conditions):
		return true, r.cancelDrain(ctx, incident, stage.QuarantineEnded)
	}

	return false, nil
}

// cancelDrain records the condition Drained False with the reason Cancelled, and keeps the drain section. why tells
// why the drain stops. The pods that left the node do not come back.
//
// The cancel clears the generation of the decision. The end of a quarantine does not change the generation of the
// Incident, so the cancel can have the generation of the decision. With no generation, the cancelled decision is
// older than the cancel, and a new decision after the cancel is not.
func (r *Reconciler) cancelDrain(ctx context.Context, incident *v1alpha1.Incident, why string) error {
	condition := drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonCancelled,
		"The drain is cancelled: "+why)

	drain := incident.Status.Drain.DeepCopy()
	if drain != nil {
		drain.ObservedGeneration = 0
	}

	return r.store.RecordDrain(ctx, incident, drain, condition)
}
