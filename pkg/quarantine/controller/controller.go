// Package controller implements the controller of the quarantine stage. It
// will keep the nodes of the open Incidents from accepting new workloads, as
// the QuarantinePolicies say. This scaffold only logs the Incidents that it
// reconciles.
package controller

import (
	"context"

	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "quarantine"

// Reconciler reconciles the Incidents for the quarantine stage.
type Reconciler struct {
	store datastore.IncidentStore
}

// NewReconciler returns a Reconciler that reads the Incidents from store.
func NewReconciler(store datastore.IncidentStore) *Reconciler {
	return &Reconciler{store: store}
}

// SetupWithManager registers the controller with mgr. The reconcile requests
// come from the source of the store, so the controller works the same with
// every store.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Complete(r)
}

// Reconcile reads one Incident. It quarantines nothing yet.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	incident, err := r.store.Get(ctx, req.Name)
	if err != nil {
		return reconcile.Result{}, err
	}

	// The logger of the request already names the Incident.
	if incident == nil {
		logger.V(2).Info("Incident deleted")

		return reconcile.Result{}, nil
	}

	logger.V(2).Info("Reconciling Incident", "generation", incident.Generation, "entries", len(incident.Spec.Incidents))

	return reconcile.Result{}, nil
}
