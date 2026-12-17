package controller

// This file is step 1 of a pass: the preconditions of the quarantine, the deletion of the Incident, and the finalizer
// of the stage. The finalizer keeps a deleted Incident until the stage lifts its quarantine from the Node in step 4.

import (
	"context"
	"fmt"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. It is the only step that handles the
// deletion of the Incident and the finalizer of the stage. The pass goes on while the Node exists and the stage can
// act on it.
//
// The finalizer comes in a pass of its own, before any change of the Node, when a failure is open or a quarantine
// holds. So the deletion of the Incident leaves no quarantine on the Node. The finalizer goes when no quarantine holds,
// and no failure is open or the Node is gone. A quarantine that holds keeps its finalizer while its Node is gone, so a
// new Node with the name gets the quarantine.
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	if incident.DeletionTimestamp != nil {
		return r.checkDeleted(ctx, incident)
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

// checkDeleted is step 1 for a deleted Incident. The deletion lifts the quarantine: a deleted Incident gets no repair
// and no new quarantine. With no quarantine that holds, or with no Node, nothing stays to lift: the step removes the
// finalizer, and the pass ends. Else the pass goes on to step 2, which decides the release.
//
// The record of the release comes before the removal of the finalizer, so the other stages see the end of the
// quarantine and stop. The next pass removes the finalizer.
func (r *Reconciler) checkDeleted(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	if !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return false, r.dropFinalizer(ctx, incident)
	}

	node, _, err := r.nodeForPass(ctx, incident.Name)
	if err != nil {
		return false, err
	}

	if node == nil {
		return false, r.dropFinalizer(ctx, incident)
	}

	return true, nil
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
