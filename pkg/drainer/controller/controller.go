// Package controller implements the controller of the drain stage. It moves
// the workloads off the quarantined nodes of the Incidents, as the
// DrainPolicies say. It records each drain in the status of its Incident. It
// ports the node-drainer of NVSentinel in Kubernetes mode, with the modes
// Evict, DeleteAfterTimeout and WaitForCompletion.
package controller

import (
	"context"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "drainer"

// pollInterval is the time between two polls of a drain that runs. A poll reads the pods and the node from the cache.
// A poll of an Evict step sends the eviction requests again for the pods that stay on the node. node-drainer uses a
// backoff from 10 seconds to 2 minutes instead.
const pollInterval = 30 * time.Second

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
// controller works the same with every store. A new Node queues its Incident, because a pass waits until the cache
// has the Node. The pods queue nothing: a drain that runs polls them, as node-drainer does.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode,
			UpdateFunc: queueReplacedNode,
		}).
		Complete(r)
}

// Reconcile drains the node of one Incident.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	return stage.ReconcileIncident(ctx, r.store, req.Name, r.drainNode)
}

// queueReplacedNode queues the Incident of a Node that someone created again
// with the same name. A relist delivers such a Node as an update.
func queueReplacedNode(
	_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	if stage.NodeReplaced(e) {
		q.Add(stage.IncidentRequest(e.ObjectNew.GetName()))
	}
}
