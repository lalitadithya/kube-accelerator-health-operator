// Package controller implements the controller of the drain stage. It moves
// the workloads off the quarantined nodes of the Incidents, as the
// DrainPolicies say. It records each drain in the status of its Incident. It
// ports the node-drainer of NVSentinel in Kubernetes mode, with the modes
// Evict, DeleteAfterTimeout and WaitForCompletion.
package controller

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// Reconciler reconciles the Incidents for the drain stage.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler
type Reconciler struct {
	store     datastore.IncidentStore
	informers *informers.Informers
	evaluator *evaluator.NodeDrainEvaluator
}

// NewReconciler returns a Reconciler that reads the Incidents from store, the pods and the nodes with informers, and
// decides the drains with evaluator.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: NewReconciler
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
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.RunNodeStore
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

// Reconcile runs one pass on the Incident of req, in the five steps of package stage.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.drainNode
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident, err := r.store.Get(ctx, req.Name)
	if err != nil || incident == nil {
		return reconcile.Result{}, err
	}

	// Step 1: check the preconditions.
	proceed, err := r.checkPreconditions(ctx, incident)
	if err != nil || !proceed {
		return reconcile.Result{}, err
	}

	// Step 2: make the decision.
	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 3: persist the decision when it changed. The write ends the pass, and its event queues the next pass.
	if !equality.Semantic.DeepEqual(decision, incident.Status.Drain) {
		return reconcile.Result{}, r.persistDecision(ctx, incident, decision)
	}

	// Step 4: execute the decision.
	condition, requeueAfter, err := r.execute(ctx, incident, decision)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 5: persist the condition when it changed.
	if conditionChanged(incident, condition) {
		if err := r.persistCondition(ctx, incident, condition); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// conditionChanged reports whether condition differs from the current condition of its type: in its status, its
// reason or its message. A condition with no type changes nothing. Reconcile checks it in its own block, so it is
// outside the cyclop limit of Reconcile.
func conditionChanged(incident *v1alpha1.Incident, condition metav1.Condition) bool {
	current := meta.FindStatusCondition(incident.Status.Conditions, condition.Type)

	return condition.Type != "" && (current == nil || current.Status != condition.Status ||
		current.Reason != condition.Reason || current.Message != condition.Message)
}

// persistDecision is step 3. It records the decision with the current condition Drained: an apply that leaves out the
// condition removes it.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.recordDecisions
func (r *Reconciler) persistDecision(ctx context.Context, incident *v1alpha1.Incident,
	decision *v1alpha1.DrainStatus) error {
	var current metav1.Condition
	if condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionDrained); condition != nil {
		current = *condition
	}

	return r.store.RecordDrain(ctx, incident, decision, current)
}

// persistCondition is step 5. It records the condition with the recorded drain section.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.finishDrains
func (r *Reconciler) persistCondition(ctx context.Context, incident *v1alpha1.Incident,
	condition metav1.Condition) error {
	return r.store.RecordDrain(ctx, incident, incident.Status.Drain, condition)
}
