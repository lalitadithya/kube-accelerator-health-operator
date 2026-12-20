package controller

import (
	"context"
	"slices"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// checkPreconditions is step 1: it reports whether the pass goes on, and whether the Incident must hold the finalizer.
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
		return finalizer, true, nil
	}

	turnedOn, err := r.turnsOn(incident, node)
	if err != nil {
		return false, finalizer, err
	}

	return finalizer == turnedOn, turnedOn, nil
}

// turnsOn reports whether the rule that decides for an open failure of the Incident on node has an enabled section.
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

// hasOpenFailure reports whether the Incident has an open failure: an entry with the status True.
func hasOpenFailure(incident *v1alpha1.Incident) bool {
	return slices.ContainsFunc(incident.Spec.Incidents, func(entry v1alpha1.IncidentEntry) bool {
		return entry.Status == metav1.ConditionTrue
	})
}

// checkDeleted is step 1 for a deleted Incident: the pass goes on only while a quarantine holds on a Node that exists.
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
