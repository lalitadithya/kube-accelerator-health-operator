// Package controller implements the controller of the drain stage. It moves
// the workloads off the nodes of the Incidents that the quarantine stage
// quarantined, as the DrainPolicies say, and records each drain in the status
// of its Incident. It is the node-drainer of NVSentinel, in its Kubernetes
// mode, with the modes Evict, DeleteAfterTimeout and WaitForCompletion.
package controller

import (
	"context"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "drainer"

// MaxRequeueBackoff is the longest wait between two polls of a running drain, as in the queue of node-drainer.
const MaxRequeueBackoff = 2 * time.Minute

// Reconciler reconciles the Incidents for the drain stage.
type Reconciler struct {
	store     datastore.IncidentStore
	informers *informers.Informers
	evaluator *evaluator.NodeDrainEvaluator
	// polls is the backoff of the polls of a running drain: it starts at --requeue-backoff-base and doubles up to
	// MaxRequeueBackoff, as the queue of node-drainer does.
	polls workqueue.TypedRateLimiter[string]
}

// NewReconciler returns a Reconciler that reads the Incidents from store, the pods and the nodes with informers, and
// decides the drains with evaluator.
func NewReconciler(store datastore.IncidentStore, informers *informers.Informers,
	evaluator *evaluator.NodeDrainEvaluator, requeueBackoffBase time.Duration) *Reconciler {
	return &Reconciler{
		store:     store,
		informers: informers,
		evaluator: evaluator,
		polls:     workqueue.NewTypedItemExponentialFailureRateLimiter[string](requeueBackoffBase, MaxRequeueBackoff),
	}
}

// SetupWithManager registers the controller with mgr. The Incidents come from
// the source of the store, so the controller works the same with every store.
// A new Node can be the node of an Incident that no pass could drain yet. The
// pods queue nothing: a running drain polls them, as node-drainer does.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1.Node{}, handler.Funcs{
			CreateFunc: queueNewNode,
			UpdateFunc: queueReplacedNode,
		}).
		Complete(r)
}

// Reconcile drains the node of one Incident.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	incident, err := r.store.Get(ctx, req.Name)
	if err != nil {
		return reconcile.Result{}, err
	}

	// The logger of the request already names the Incident.
	if incident == nil {
		r.polls.Forget(req.Name)
		logger.V(4).Info("No Incident")

		return reconcile.Result{}, nil
	}

	logger.V(4).Info("Reconciling Incident", "generation", incident.Generation)

	return r.drainNode(ctx, incident)
}

// queueNewNode queues the Incident of a Node that the watch adds after the
// start.
func queueNewNode(
	_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	if !e.IsInInitialList {
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: e.Object.GetName()}})
	}
}

// queueReplacedNode queues the Incident of a Node that someone created again
// with the same name. A relist delivers such a Node as an update.
func queueReplacedNode(
	_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	if e.ObjectOld.GetUID() != e.ObjectNew.GetUID() {
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: e.ObjectNew.GetName()}})
	}
}
