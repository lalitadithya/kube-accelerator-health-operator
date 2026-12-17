// Package controller is the controller of the quarantine stage. It applies the QuarantinePolicies to the nodes of the
// open Incidents, so that the nodes get no new workloads. It records each quarantine in the status of its Incident. It
// ports fault-quarantine of NVSentinel in Kubernetes mode.
package controller

import (
	"context"

	v1 "k8s.io/api/core/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "quarantine"

// record is what the stage records in the status of an Incident: the quarantine section and the condition
// Quarantined. It is the record of step 4.
type record = stage.Record[v1alpha1.QuarantineStatus]

// Reconciler reconciles the Incidents for the quarantine stage.
type Reconciler struct {
	store    datastore.IncidentStore
	nodes    *nodeClient
	ruleSets *ruleset.Evaluator[quarantineRuleSet]
	breakers []namedBreaker
}

// NewReconciler returns a Reconciler for the Incidents of store. It reads the Nodes from reader, the cache of the
// manager, and from the API server with nodes where the cache can lag. It patches the Nodes with nodes, and applies
// the rule sets of policies.
func NewReconciler(store datastore.IncidentStore, reader client.Reader, nodes typedcorev1.NodeInterface,
	policies *Policies) *Reconciler {
	return &Reconciler{
		store:    store,
		nodes:    &nodeClient{nodes: nodes, cache: reader, nodePatcher: kubeclient.NodePatcher{FieldManager: Name}},
		ruleSets: policies.ruleSets,
		breakers: policies.breakers,
	}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with each store. Each write of the status queues the next pass, and so does the condition
// Revalidated, which allows the release. A new Node can need a quarantine. A Node that lost a part of a quarantine
// needs a repair. A deleted Node lets a deleted Incident go. These Node events queue the Incident of the node. The
// controller reads the QuarantinePolicies only when it starts.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode,
			UpdateFunc: queueChangedNode,
			DeleteFunc: queueDeletedNode,
		}).
		Complete(r)
}

// Reconcile runs one pass of the five steps of package stage on the Incident of req.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	return stage.Reconcile(ctx, req, r.store.Get, stage.Controller[*v1alpha1.Incident, *decision, record](r))
}

// CheckPreconditions is step 1. It lifts the quarantine of a deleted Incident, and handles the finalizer of the stage:
// the finalizer comes before the first change of the Node, and goes when no quarantine holds the node (see
// preconditions.go). The pass goes on while the Node exists and the stage can act on it.
func (r *Reconciler) CheckPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	return r.checkPreconditions(ctx, incident)
}

// Decide is step 2. It evaluates the QuarantinePolicies for the open failures, and decides the quarantine: a start, a
// growth, a release, a pause, a hold, a resume, Stopped, or the recorded quarantine.
func (r *Reconciler) Decide(ctx context.Context, incident *v1alpha1.Incident) (*decision, bool, error) {
	return r.decideQuarantine(ctx, incident)
}

// PersistDecision is step 3. The quarantine skips it for a fast response: step 4 applies the decision to the Node in
// the same pass, and step 5 records the decision with its condition. Thus a failed node gets no new workloads one pass
// earlier. The record of a quarantine comes after its Node update, so a record never names a quarantine that the
// Node does not have.
func (r *Reconciler) PersistDecision(context.Context, *v1alpha1.Incident, *decision) (bool, error) {
	return false, nil
}

// Execute is step 4. It applies the decision to the Node in one Node update: the quarantine, which also applies again a
// part that the Node lacks, or the release. The circuit breakers stop a decision that changes a quarantine.
func (r *Reconciler) Execute(ctx context.Context, incident *v1alpha1.Incident,
	d *decision) (stage.Execution[record], error) {
	return r.executeQuarantine(ctx, incident, d)
}

// PersistCondition is step 5. It records the quarantine with its new condition.
func (r *Reconciler) PersistCondition(ctx context.Context, incident *v1alpha1.Incident, change record) error {
	return stage.Persist(ctx, incident, change, r.store.RecordQuarantine)
}
