// Package controller implements the remediation stage. After the drain stage drained the node of an Incident, the stage
// creates a RemediationRequest that a remediation plugin performs, as the RemediationPolicies say. When the failures of
// the node are resolved after a full drain, it revalidates the node with a ValidationRequest. It records both in the
// status of the Incident. It ports fault-remediation of NVSentinel in Kubernetes mode, for the first step of the
// recovery ladder, and the post-remediation validation of fault-quarantine.
package controller

import (
	"context"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/revalidation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "remediation"

// Reconciler reconciles the Incidents for the remediation stage.
type Reconciler struct {
	store       datastore.IncidentStore
	policies    *evaluator.Policies
	requests    *requests.Client
	validations *revalidation.Client
	// nodes reads the Nodes from the API server. The controller keeps no Node cache, as fault-remediation does: it
	// reads a Node only when a pass needs one.
	nodes client.Reader
}

// NewReconciler returns the Reconciler of the remediation stage. nodes must read the Nodes from the API server.
func NewReconciler(store datastore.IncidentStore, policies *evaluator.Policies, requests *requests.Client,
	validations *revalidation.Client, nodes client.Reader) *Reconciler {
	return &Reconciler{store: store, policies: policies, requests: requests, validations: validations, nodes: nodes}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with every store. A change of a RemediationRequest or of a ValidationRequest queues the
// Incident that controls it. So a request in progress needs no poll, unlike the maintenance CRs of fault-remediation.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1alpha1.RemediationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Complete(r)
}

// Reconcile runs one pass of the stage for the Incident of req.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	return stage.ReconcileIncident(ctx, r.store, req.Name, r.remediateNode)
}
