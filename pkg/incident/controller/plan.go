package controller

import (
	"context"
	"fmt"

	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// plan returns the action of a reconcile on incident, and the copies of an escalation.
func (r *Reconciler) plan(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
) (action, []incidentv1alpha1.IncidentEntry, error) {
	switch {
	case incident.DeletionTimestamp != nil:
		klog.FromContext(ctx).V(2).Info("Skipped the reconcile: the Incident is deleted", "node", incident.Name)

		return actionNone, nil, nil
	case r.expired(ctx, incident):
		return actionReap, nil, nil
	case r.resolvable(incident):
		return actionResolve, nil, nil
	}

	copies, err := r.wantedCopies(incident)
	if err != nil {
		return actionNone, nil, fmt.Errorf("failed to find the copies of the escalations: %w", err)
	}

	if copiesChanged(&incident.Spec, copies) {
		return actionEscalate, copies, nil
	}

	return actionNone, nil, nil
}

// apply runs next on incident with its one write, or requeues at the wait of the TTL rule for actionNone.
func (r *Reconciler) apply(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	next action,
	copies []incidentv1alpha1.IncidentEntry,
) (reconcile.Result, error) {
	switch next {
	case actionReap:
		return r.reap(ctx, incident)
	case actionResolve:
		return reconcile.Result{}, r.resolve(ctx, incident)
	case actionEscalate:
		return reconcile.Result{}, r.escalate(ctx, incident, copies)
	case actionNone:
		return reconcile.Result{RequeueAfter: r.ttlWait(incident)}, nil
	}

	return reconcile.Result{}, fmt.Errorf("the plan of node %s has the unknown action %d", incident.Name, next)
}
