package controller

// This file is step 1 of a pass: the preconditions of the drain, and its cancellation. The stage cancels a drain in
// progress when the quarantine of the node ends, or when the failures of the node are resolved. It records its
// condition False with the reason Cancelled, so the Incident says what stopped and why. It ports endOldSession of
// node-drainer in Kubernetes mode.

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions reports whether the pass goes on to step 2. The condition Drained is the state of the drain: a
// node with no condition has no decision. A drain that ended needs no pass.
//
// A deleted Incident gets no new drain and no eviction. The quarantine stage lifts its quarantine, and the end of the
// quarantine cancels a drain in progress.
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	conditions := incident.Status.Conditions
	drained := v1alpha1.ConditionReason(conditions, v1alpha1.ConditionDrained)
	resolved := v1alpha1.IncidentResolved(&incident.Spec)

	if cancelled, err := r.cancelIfSessionEnded(ctx, incident, drained, resolved); cancelled {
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

// cancelIfSessionEnded is the session check. It ports endOldSession of node-drainer. It cancels a drain in progress
// when the Incident has no open failure, or when the quarantine no longer holds the node. It returns true when it
// cancels the drain.
func (r *Reconciler) cancelIfSessionEnded(ctx context.Context, incident *v1alpha1.Incident, drained string,
	resolved bool) (bool, error) {
	if drained != v1alpha1.ReasonInProgress {
		return false, nil
	}

	conditions := incident.Status.Conditions

	switch {
	case resolved:
		return true, r.cancelDrain(ctx, incident, "the failures of the node are resolved")
	case !v1alpha1.QuarantineHolds(conditions):
		return true, r.cancelDrain(ctx, incident, stage.QuarantineEnded)
	}

	return false, nil
}

// cancelDrain records the condition Drained False with the reason Cancelled, and keeps the drain section. why tells
// why the drain stops. The pods that left the node do not come back.
func (r *Reconciler) cancelDrain(ctx context.Context, incident *v1alpha1.Incident, why string) error {
	condition := drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonCancelled,
		"The drain is cancelled: "+why)
	if err := r.store.RecordDrain(ctx, incident, incident.Status.Drain, condition); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Cancelled the drain", "node", incident.Name, "message", condition.Message)

	return nil
}
