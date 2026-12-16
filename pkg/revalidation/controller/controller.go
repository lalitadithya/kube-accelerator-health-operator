// Package controller implements the revalidation stage. While the quarantine holds the node of an Incident, the stage
// keeps the tests of the rules of the RemediationPolicies that match the open failures. When the failures are resolved
// after a full drain, and the remediation stage ended its remediation, it validates the node with a ValidationRequest.
// It records both in the status of the Incident. It ports the post-remediation validation of fault-quarantine of
// NVSentinel.
package controller

import (
	"context"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "revalidation"

// Reconciler reconciles the Incidents for the revalidation stage.
type Reconciler struct {
	store       datastore.IncidentStore
	tests       *evaluator.Tests
	validations *requests.Client
	// nodes reads the Nodes from the API server. The controller keeps no Node cache, as the remediation controller: it
	// reads a Node only when a pass evaluates the rules of the tests.
	nodes client.Reader
}

// NewReconciler returns the Reconciler of the revalidation stage. nodes must read the Nodes from the API server.
func NewReconciler(store datastore.IncidentStore, tests *evaluator.Tests, validations *requests.Client,
	nodes client.Reader) *Reconciler {
	return &Reconciler{store: store, tests: tests, validations: validations, nodes: nodes}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with every store. A change of a ValidationRequest queues the Incident that controls it. So
// a request in progress needs no poll.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Complete(r)
}

// Reconcile runs one pass of the stage for the Incident of req.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	return stage.ReconcileIncident(ctx, r.store, req.Name, r.revalidateNode)
}
