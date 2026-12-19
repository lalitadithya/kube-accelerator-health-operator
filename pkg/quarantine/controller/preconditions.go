package controller

// This file is step 1 of a pass: the preconditions of the quarantine, the deletion of the Incident, and the finalizer
// of the stage. The finalizer keeps a deleted Incident until the stage lifts its quarantine from the Node in step 4.

import (
	"context"
	"slices"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// checkPreconditions is step 1. It reports whether the pass goes on to step 2, and whether the Incident must hold the
// finalizer of the stage. It is the only step that handles the deletion of the Incident and the finalizer of the
// stage. A pass that changes the finalizer ends: Reconcile writes the change. The step writes nothing, and it does not
// go on after an error. The pass goes on while the Node exists. The quarantine is the first stage, so it waits for no
// condition. Only its release waits for the condition Revalidated (see decideRelease).
//
// The finalizer comes in a pass of its own, before any change of the Node, when a failure is open or a quarantine
// holds. So the deletion of the Incident leaves no quarantine on the Node. The finalizer goes when no quarantine holds,
// and no failure is open or the Node is gone. A quarantine that holds keeps its finalizer while its Node is gone. The
// TTL controller then deletes the Incident, and the pass of the deletion removes the finalizer.
//
// With no quarantine that holds, the stage needs the finalizer only for a quarantine that its policy turns on: the rule
// that decides for an open failure has an enabled quarantine section. Else the pass goes on with no finalizer. It
// records Skipped or the current condition for the generation of a resolved Incident, or nothing: a stage that its
// policy stops writes nothing.
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) (proceed, finalizer bool,
	err error) {
	finalizer = controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer)
	if incident.DeletionTimestamp != nil {
		return r.checkDeleted(ctx, incident, finalizer)
	}

	node, _, err := r.nodeForPass(ctx, incident.Name)
	if err != nil {
		return false, finalizer, err
	}

	holds := v1alpha1.QuarantineHolds(incident.Status.Conditions)

	switch {
	case node == nil && holds:
		klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node", incident.Name, "why",
			"the Node of the quarantine is gone: the TTL controller deletes the Incident")

		return false, finalizer, nil
	case node == nil:
		return false, false, nil
	case holds:
		// A pass that adds the finalizer ends with the write.
		return finalizer, true, nil
	}

	turnedOn, err := r.turnsOn(incident, node)
	if err != nil {
		return false, finalizer, err
	}

	// A pass that adds the finalizer ends with the write, before the first change of the Node. A pass that removes it
	// also ends with the write.
	return finalizer == turnedOn, turnedOn, nil
}

// turnsOn reports whether the policy of the stage turns a quarantine on for an open failure of the Incident on node:
// the rule that decides has an enabled quarantine section.
func (r *Reconciler) turnsOn(incident *v1alpha1.Incident, node *v1.Node) (bool, error) {
	if !hasOpenFailure(incident) {
		return false, nil
	}

	rule, err := r.decideRule(incident, node)
	if err != nil {
		return false, err
	}

	return rule.Section != nil && rule.Section.Enabled, nil
}

// hasOpenFailure reports whether the Incident has an open failure: an entry with the status True. Only an open failure
// can start a quarantine.
func hasOpenFailure(incident *v1alpha1.Incident) bool {
	return slices.ContainsFunc(incident.Spec.Incidents, func(entry v1alpha1.IncidentEntry) bool {
		return entry.Status == metav1.ConditionTrue
	})
}

// checkDeleted is step 1 for a deleted Incident. The deletion lifts the quarantine: a deleted Incident gets no repair
// and no new quarantine. With no quarantine that holds, or with no Node, nothing stays to lift: the finalizer goes, and
// the pass ends. Else the pass goes on to step 2, which decides the release. finalizer reports whether the Incident has
// the finalizer of the stage.
//
// The record of the release comes before the removal of the finalizer, so the other stages see the end of the
// quarantine and stop. The next pass removes the finalizer.
func (r *Reconciler) checkDeleted(ctx context.Context, incident *v1alpha1.Incident, finalizer bool) (bool, bool,
	error) {
	if !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return false, false, nil
	}

	node, _, err := r.nodeForPass(ctx, incident.Name)
	if err != nil {
		return false, finalizer, err
	}

	if node == nil {
		return false, false, nil
	}

	return true, finalizer, nil
}
