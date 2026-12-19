// Package controller implements the controller of the drain stage. It moves
// the workloads off the quarantined nodes of the Incidents, as the drain
// sections of the PipelinePolicies say. It records each drain in the status of
// its Incident. It ports the node-drainer of NVSentinel in Kubernetes mode,
// with the modes Evict, DeleteAfterTimeout and WaitForCompletion.
package controller

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "drainer"

// Reconciler reconciles the Incidents for the drain stage.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler
type Reconciler struct {
	// client reads the Incidents from the cache of the manager, and writes the status of the stage.
	client client.Client
	// writes holds the replies of the last writes of the stage, for a cache that lags them.
	writes    *stage.LastWrites
	informers *informers.Informers
	evaluator *evaluator.NodeDrainEvaluator
}

// NewReconciler returns a Reconciler that reads the Incidents with c, the client of the manager, and writes them with
// c. It reads the pods and the nodes with informers, and decides the drains with evaluator.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: NewReconciler
func NewReconciler(c client.Client, informers *informers.Informers,
	evaluator *evaluator.NodeDrainEvaluator) *Reconciler {
	return &Reconciler{
		client:    c,
		writes:    stage.NewLastWrites(cachedIncident),
		informers: informers,
		evaluator: evaluator,
	}
}

// SetupWithManager registers the controller with mgr. Each change of an Incident queues the Incident, so each write of
// the status queues the next pass. A new Node queues its Incident, because a pass waits until the cache has the Node.
// A change of a pod queues the Incident of its node while the drain of the node runs. So a drain that waits for its
// pods needs no poll, unlike node-drainer.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.RunNodeStore
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&v1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode,
		}).
		Watches(&v1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.drainOfPod)).
		Complete(r)
}

// Reconcile runs one pass on the Incident of req, in the five steps of package stage.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.drainNode
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident, err := r.getIncident(ctx, req.Name)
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

// getIncident reads the Incident named name from the cache of the manager. While the cache has an older version, it
// returns the reply of the last write of the stage. It returns nil when the cache has no such Incident.
func (r *Reconciler) getIncident(ctx context.Context, name string) (*v1alpha1.Incident, error) {
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, client.ObjectKey{Name: name}, incident); err != nil {
		if apierrors.IsNotFound(err) {
			r.writes.Forget(name)

			return nil, nil
		}

		return nil, err
	}

	return r.writes.Latest(incident), nil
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

	return r.record(ctx, incident, decision, current)
}

// persistCondition is step 5. It records the condition with the recorded drain section.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.finishDrains
func (r *Reconciler) persistCondition(ctx context.Context, incident *v1alpha1.Incident,
	condition metav1.Condition) error {
	return r.record(ctx, incident, incident.Status.Drain, condition)
}

// record applies the drain section and the condition Drained, and no other field.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordDrain
func (r *Reconciler) record(ctx context.Context, incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus,
	condition metav1.Condition) error {
	reply, err := stage.Record(ctx, r.client, incident, Name, &v1alpha1.IncidentStatus{Drain: drain}, condition)
	if err != nil {
		return err
	}

	return r.writes.Remember(reply)
}
