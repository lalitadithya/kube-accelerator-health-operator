// Package controller implements the controller of the drain stage. It moves
// the workloads off the quarantined nodes of the Incidents, as the
// DrainPolicies say. It records each drain in the status of its Incident. It
// ports the node-drainer of NVSentinel in Kubernetes mode, with the modes
// Evict, DeleteAfterTimeout and WaitForCompletion.
package controller

import (
	"context"

	v1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "drainer"

// record is what the stage records in the status of an Incident: the drain section and the condition Drained. It is
// the decision of step 2 and the record of step 4.
type record = stage.Record[v1alpha1.DrainStatus]

// Reconciler reconciles the Incidents for the drain stage.
type Reconciler struct {
	store     datastore.IncidentStore
	informers *informers.Informers
	evaluator *evaluator.NodeDrainEvaluator
}

// NewReconciler returns a Reconciler that reads the Incidents from store, the pods and the nodes with informers, and
// decides the drains with evaluator.
func NewReconciler(store datastore.IncidentStore, informers *informers.Informers,
	evaluator *evaluator.NodeDrainEvaluator) *Reconciler {
	return &Reconciler{
		store:     store,
		informers: informers,
		evaluator: evaluator,
	}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with every store. Each write of the status queues the next pass. A new Node queues its
// Incident, because a pass waits until the cache has the Node. A change of a pod queues the Incident of its node while
// the drain of the node runs. So a drain that waits for its pods needs no poll, unlike node-drainer.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode,
			UpdateFunc: queueReplacedNode,
		}).
		Watches(&v1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.drainOfPod)).
		Complete(r)
}

// Reconcile runs one pass of the five steps of package stage on the Incident of req.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	return stage.Reconcile(ctx, req, r.store.Get, stage.Controller[*v1alpha1.Incident, record, record](r))
}

// CheckPreconditions is step 1. The stage drains only while the quarantine holds the node, and the cache has the
// Node. It cancels a drain in progress when the quarantine ends, or when the failures are resolved (see cancel.go).
func (r *Reconciler) CheckPreconditions(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	return r.checkPreconditions(ctx, incident)
}

// Decide is step 2. It returns the recorded drain, or decides a new one from the DrainPolicies. A partial drain that
// the open failures outgrow becomes a wider drain.
func (r *Reconciler) Decide(ctx context.Context, incident *v1alpha1.Incident) (record, bool, error) {
	return r.decideDrain(ctx, incident)
}

// PersistDecision is step 3. It records the decision. The write ends the pass, and its event queues the next pass.
func (r *Reconciler) PersistDecision(ctx context.Context, incident *v1alpha1.Incident, decision record) (bool, error) {
	return true, stage.Persist(ctx, incident, decision, r.store.RecordDrain)
}

// Execute is step 4. It runs the next step of the drain in progress: the evictions or the deletions of one mode, or a
// check of the pods. It returns the end of the drain when no selected pod stays.
func (r *Reconciler) Execute(ctx context.Context, incident *v1alpha1.Incident,
	decision record) (stage.Execution[record], error) {
	return r.runDrain(ctx, incident, decision)
}

// PersistCondition is step 5. It records the end of the drain.
func (r *Reconciler) PersistCondition(ctx context.Context, incident *v1alpha1.Incident, change record) error {
	return stage.Persist(ctx, incident, change, r.store.RecordDrain)
}
