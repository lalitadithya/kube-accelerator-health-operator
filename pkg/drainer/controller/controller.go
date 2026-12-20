package controller

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	writes *stage.LastWrites
	// informers reads the pods and the nodes, and evicts and deletes pods.
	informers *informers.Informers
	// evaluator decides the drains and their next steps.
	evaluator *evaluator.NodeDrainEvaluator
}

// NewReconciler returns a Reconciler with the client c of the manager, the informers and the evaluator.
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

// SetupWithManager registers the controller with mgr: it watches the Incidents, the new Nodes and the pods.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.RunNodeStore
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&v1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode,
		}).
		Watches(&v1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.drainOfPod)).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
}

// Reconcile runs one pass on the Incident of req, in the five steps of package stage.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.drainNode
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident, err := r.getIncident(ctx, req.Name)
	if err != nil || incident == nil {
		return reconcile.Result{}, err
	}

	proceed, err := r.checkPreconditions(ctx, incident)
	if err != nil || !proceed {
		return reconcile.Result{}, err
	}

	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, err
	}

	if decisionChanged(incident, decision) || decision.failure != nil {
		return reconcile.Result{}, r.persistDecision(ctx, incident, decision)
	}

	condition, requeueAfter, err := r.execute(ctx, incident, decision)

	if stage.ConditionChanged(incident, condition) {
		if err := r.persistCondition(ctx, incident, condition); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, err
}

// decisionChanged reports whether the drain section or the condition of the decision differs from the recorded one.
func decisionChanged(incident *v1alpha1.Incident, d decision) bool {
	return !equality.Semantic.DeepEqual(d.drain, incident.Status.Drain) || stage.ConditionChanged(incident, d.condition)
}

// getIncident returns the cached Incident, the newer reply of the last write of the stage, or nil when it is gone.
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

// persistDecision is step 3: it records the decision when it changed, and then returns the failure of the decision.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.recordDecisions
func (r *Reconciler) persistDecision(ctx context.Context, incident *v1alpha1.Incident, d decision) error {
	if decisionChanged(incident, d) {
		if err := r.record(ctx, incident, d.drain, d.condition); err != nil {
			return err
		}
	}

	return d.failure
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
