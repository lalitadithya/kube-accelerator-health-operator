// Package controller implements the remediation stage. After the drain stage drained the node of an Incident, the stage
// creates a RemediationRequest that a remediation plugin performs, as the RemediationPolicies say. It records the
// remediation in the status of the Incident. It only remediates: the revalidation stage validates the node after the
// failures are resolved. It ports fault-remediation of NVSentinel in Kubernetes mode, for the first step of the
// recovery ladder.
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "remediation"

// record is what the stage records in the status of an Incident: the remediation section and the condition
// Remediated. It is the decision of step 2 and the record of step 4.
type record = stage.Record[v1alpha1.RemediationStatus]

// Reconciler reconciles the Incidents for the remediation stage.
type Reconciler struct {
	store    datastore.IncidentStore
	policies *evaluator.Policies
	requests *requests.Client
	// nodes reads the Nodes from the API server. The controller keeps no Node cache, as fault-remediation does: it
	// reads a Node only when a pass needs one.
	nodes client.Reader
}

// NewReconciler returns the Reconciler of the remediation stage. nodes must read the Nodes from the API server.
func NewReconciler(store datastore.IncidentStore, policies *evaluator.Policies, requests *requests.Client,
	nodes client.Reader) *Reconciler {
	return &Reconciler{store: store, policies: policies, requests: requests, nodes: nodes}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with every store. Each write of the status queues the next pass. A change of a
// RemediationRequest queues the Incident that controls it. So a request in progress needs no poll, unlike the
// maintenance CRs of fault-remediation.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1alpha1.RemediationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Complete(r)
}

// Reconcile runs one pass of the five steps of package stage on the Incident of req.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	return stage.Reconcile(ctx, req, r.store.Get, stage.Controller[*v1alpha1.Incident, record, record](r))
}

// CheckPreconditions is step 1. The stage acts only while the quarantine holds the node, after a drain that
// succeeded. It cancels a remediation in progress when the quarantine ends, or when the failures are resolved (see
// cancel.go).
func (r *Reconciler) CheckPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	return r.checkPreconditions(ctx, incident)
}

// Decide is step 2. It returns the recorded remediation, or decides a new one from the RemediationPolicies.
func (r *Reconciler) Decide(ctx context.Context, incident *v1alpha1.Incident) (record, bool, error) {
	return r.decideRemediation(ctx, incident)
}

// PersistDecision is step 3. It records the decision. The write ends the pass, and its event queues the next pass.
func (r *Reconciler) PersistDecision(ctx context.Context, incident *v1alpha1.Incident, decision record) (bool, error) {
	return true, stage.Persist(ctx, incident, decision, r.store.RecordRemediation)
}

// Execute is step 4. It creates the RemediationRequest of a Pending remediation, or reads the request of a
// remediation in progress.
func (r *Reconciler) Execute(ctx context.Context, incident *v1alpha1.Incident,
	decision record) (stage.Execution[record], error) {
	return r.advance(ctx, incident, decision)
}

// PersistCondition is step 5. It records the remediation with its new condition.
func (r *Reconciler) PersistCondition(ctx context.Context, incident *v1alpha1.Incident, change record) error {
	return stage.Persist(ctx, incident, change, r.store.RecordRemediation)
}
