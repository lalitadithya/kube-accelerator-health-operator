package controller

// This file is step 1 of a pass: the preconditions of the quarantine, the deletion of the Incident, and the finalizer
// of the stage. The finalizer keeps a deleted Incident until the stage lifts its quarantine from the Node.

import (
	"context"
	"fmt"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// checkPreconditions reports whether the pass goes on to step 2. It is the only step that handles the deletion of the
// Incident and the finalizer. The deletion lifts the quarantine: a deleted Incident gets no repair and no new
// quarantine.
//
// The finalizer comes in a pass of its own, before any change of the Node, when a failure is open or a quarantine
// holds. So the deletion of the Incident leaves no quarantine on the Node. The finalizer goes when no quarantine holds,
// and no failure is open or the Node is gone. A quarantine that holds keeps its finalizer while its Node is gone, so a
// new Node with the name gets the quarantine.
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	if incident.DeletionTimestamp != nil {
		return false, r.releaseDeleted(ctx, incident)
	}

	node, _, err := r.nodeForPass(ctx, incident.Name)
	if err != nil {
		return false, err
	}

	holds := v1alpha1.QuarantineHolds(incident.Status.Conditions)

	switch {
	case node == nil && holds:
		klog.FromContext(ctx).V(4).Info("The Node of the quarantine is gone: the quarantine waits for a Node with "+
			"the name", "node", incident.Name)

		return false, nil
	case node == nil, !holds && !hasOpenFailure(incident):
		return false, r.dropFinalizer(ctx, incident)
	case !controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer):
		return false, r.addFinalizer(ctx, incident)
	default:
		return true, nil
	}
}

// hasOpenFailure reports whether the Incident has an open failure: an entry with the status True. Only an open failure
// can start a quarantine.
func hasOpenFailure(incident *v1alpha1.Incident) bool {
	return slices.ContainsFunc(incident.Spec.Incidents, func(entry v1alpha1.IncidentEntry) bool {
		return entry.Status == metav1.ConditionTrue
	})
}

// releaseDeleted is the deletion step of a pass. It lifts the quarantine of a deleted Incident with release, whatever
// the failures and the condition Revalidated say. The record of the release comes before the removal of the
// finalizer, so the other stages see the end of the quarantine and stop. The next pass removes the finalizer. With no
// quarantine that holds, or with no Node, the step removes the finalizer at once.
//
// The circuit breakers do not stop the deletion step, and it counts nothing for them, as for a repair. The deletion is
// an action on the Incident, the source of truth, and the step applies it to the Node.
func (r *Reconciler) releaseDeleted(ctx context.Context, incident *v1alpha1.Incident) error {
	if !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return r.dropFinalizer(ctx, incident)
	}

	node, _, err := r.nodeForPass(ctx, incident.Name)
	if err != nil {
		return err
	}

	if node == nil {
		return r.dropFinalizer(ctx, incident)
	}

	if err := r.unquarantine(ctx, node, incident.Status.Quarantine); err != nil {
		return err
	}

	condition := quarantineCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined, incidentDeleted)
	if err := r.store.RecordQuarantine(ctx, incident, nil, condition); err != nil {
		return fmt.Errorf("failed to record the release of node %s: %w", node.Name, err)
	}

	klog.FromContext(ctx).Info("Unquarantined node", "node", node.Name, "message", incidentDeleted)

	return nil
}

// addFinalizer adds the finalizer of the stage to the Incident, before the first change of its Node.
func (r *Reconciler) addFinalizer(ctx context.Context, incident *v1alpha1.Incident) error {
	if err := r.store.SetQuarantineFinalizer(ctx, incident, true); err != nil {
		return fmt.Errorf("failed to add the finalizer to Incident %s: %w", incident.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Added the finalizer before the quarantine of the node", "node", incident.Name)

	return nil
}

// dropFinalizer removes the finalizer of the stage from an Incident whose node no quarantine holds.
func (r *Reconciler) dropFinalizer(ctx context.Context, incident *v1alpha1.Incident) error {
	if !controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer) {
		return nil
	}

	if err := r.store.SetQuarantineFinalizer(ctx, incident, false); err != nil {
		return fmt.Errorf("failed to remove the finalizer from Incident %s: %w", incident.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Removed the finalizer: no quarantine holds the node", "node", incident.Name)

	return nil
}
