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

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "revalidation"

// record is what the stage records in the status of an Incident: the revalidation section and the condition
// Revalidated. It is the decision of step 2 and the record of step 4. A condition with no type leaves out the
// condition: the stage records its tests before the revalidation starts.
type record = stage.Record[v1alpha1.RevalidationStatus]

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
// controller works the same with every store. Each write of the status queues the next pass. A change of a
// ValidationRequest queues the Incident that controls it. So a request in progress needs no poll.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Complete(r)
}

// Reconcile runs one pass of the five steps of package stage on the Incident of req.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	return stage.Reconcile(ctx, req, r.store.Get, stage.Controller[*v1alpha1.Incident, record, record](r))
}

// CheckPreconditions is step 1. The stage acts only while the quarantine holds the node. After the resolution of the
// failures, it waits until the remediation stage ends its remediation. It cancels a revalidation in progress when the
// quarantine ends (see cancel.go).
func (r *Reconciler) CheckPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	return r.checkPreconditions(ctx, incident)
}

// Decide is step 2. While a failure is open, it decides the tests of the node (see tests.go). After the resolution,
// it decides whether the node gets a validation (see revalidate.go).
func (r *Reconciler) Decide(ctx context.Context, incident *v1alpha1.Incident) (record, bool, error) {
	if !v1alpha1.IncidentResolved(&incident.Spec) {
		return r.decideTests(ctx, incident)
	}

	decision, changed := decideRevalidation(incident)

	return decision, changed, nil
}

// PersistDecision is step 3. It records the decision. The write ends the pass, and its event queues the next pass.
func (r *Reconciler) PersistDecision(ctx context.Context, incident *v1alpha1.Incident, decision record) (bool, error) {
	return true, stage.Persist(ctx, incident, decision, r.store.RecordRevalidation)
}

// Execute is step 4. After the resolution of the failures, it creates the ValidationRequest of the revalidation, or
// reads the request of a revalidation in progress.
func (r *Reconciler) Execute(ctx context.Context, incident *v1alpha1.Incident,
	decision record) (stage.Execution[record], error) {
	return r.advance(ctx, incident, decision)
}

// PersistCondition is step 5. It records the revalidation with its new condition.
func (r *Reconciler) PersistCondition(ctx context.Context, incident *v1alpha1.Incident, change record) error {
	return stage.Persist(ctx, incident, change, r.store.RecordRevalidation)
}
