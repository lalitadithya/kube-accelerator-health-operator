package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of the resolve.
const Name = "incident-controller"

// Reconciler does the first case that an Incident needs: the undo, a TTL delete, the resolve, or the Node conditions.
type Reconciler struct {
	// client reads the Incidents and the Nodes from the cache, writes the Incidents, and applies the Node conditions.
	client client.Client
	// live reads the metadata of the Nodes from the API server: their UIDs and the managers of their conditions.
	live client.Reader
	// ttl is the time with no activity after which a TTL rule deletes an Incident.
	ttl time.Duration
	// clock gives the time of the TTL rule and of the conditions.
	clock clock.PassiveClock
}

// NewReconciler returns a Reconciler with the client c of the cache, the reader live of the API server, ttl and clk.
func NewReconciler(c client.Client, live client.Reader, ttl time.Duration, clk clock.PassiveClock) *Reconciler {
	return &Reconciler{client: c, live: live, ttl: ttl, clock: clk}
}

// SetupWithManager registers the controller with mgr, with a watch of the Incidents and of the Nodes.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&corev1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode(r.client),
			UpdateFunc: r.queueChangedNode,
			DeleteFunc: r.queueDeletedNode,
		}).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile runs one pass on the Incident of req: it does the first of the four cases that applies, and returns.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}

	err := r.client.Get(ctx, req.NamespacedName, incident)
	if apierrors.IsNotFound(err) {
		deleteGauges(req.Name)

		return reconcile.Result{}, nil
	}

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to read the Incident: %w", err)
	}

	setGauges(incident)

	if incident.DeletionTimestamp != nil {
		return r.removeConditions(ctx, incident)
	}

	expired, err := r.expired(ctx, incident)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to match the TTL rules: %w", err)
	}

	switch {
	case expired:
		return r.deleteExpired(ctx, incident)
	case resolvable(incident):
		return reconcile.Result{}, r.resolve(ctx, incident)
	default:
		return r.syncConditions(ctx, incident)
	}
}

// queueChangedNode queues the Incidents of a Node with a new UID, or with a change of a condition of a failure type.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.nodeTriggers
func (r *Reconciler) queueChangedNode(
	ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	oldNode, oldOK := e.ObjectOld.(*corev1.Node)
	newNode, newOK := e.ObjectNew.(*corev1.Node)

	if !oldOK || !newOK || oldNode.UID != newNode.UID ||
		!sameConditions(ownConditions(oldNode.Status.Conditions), ownConditions(newNode.Status.Conditions)) {
		stage.QueueIncidents(ctx, r.client, e.ObjectNew.GetName(), q)
	}
}

// queueDeletedNode queues the Incidents of a deleted Node: a TTL rule deletes them.
func (r *Reconciler) queueDeletedNode(
	ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	stage.QueueIncidents(ctx, r.client, e.Object.GetName(), q)
}
