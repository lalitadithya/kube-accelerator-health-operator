package ttl

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "incident-ttl"

// Reconciler deletes the Incidents that a rule of the package matches.
type Reconciler struct {
	// client reads the Incidents and the Nodes from the cache, and deletes the Incidents.
	client client.Client
	// live reads the metadata of the Nodes from the API server.
	live client.Reader
	// ttl is the age of an Incident for rule 4.
	ttl time.Duration
	// clock gives the time of rule 4.
	clock clock.PassiveClock
}

// NewReconciler returns a Reconciler that reads the cache and deletes with c, and reads the API server with live.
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
			UpdateFunc: r.queueReplacedNode,
			DeleteFunc: r.queueDeletedNode,
		}).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile runs one pass on the Incident of req, with the steps 1, 2 and 4 of package stage, and sets its gauges.
// NVSentinel: janitor/pkg/ttl/nodehealth.go: nodeHealthReconciler.Reconcile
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

	if !r.checkPreconditions(ctx, incident) {
		return reconcile.Result{}, nil
	}

	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to match the rules: %w", err)
	}

	requeueAfter, err := r.execute(ctx, incident, decision)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to execute the decision: %w", err)
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// checkPreconditions is step 1: it reports whether the pass goes on, which is false for a deleted Incident.
// NVSentinel: janitor/pkg/ttl/ttl.go: skipEarly
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) bool {
	if incident.DeletionTimestamp == nil {
		return true
	}

	klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node",
		v1alpha1.NodeName(&incident.Spec), "why", "the Incident is deleted")

	return false
}

// queueReplacedNode queues the Incidents of a Node that someone created again with the same name: rule 2 can match.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.nodeTriggers
func (r *Reconciler) queueReplacedNode(
	ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	if e.ObjectOld.GetUID() != e.ObjectNew.GetUID() {
		stage.QueueIncidents(ctx, r.client, e.ObjectNew.GetName(), q)
	}
}

// queueDeletedNode queues the Incidents of a deleted Node: rule 1 can match.
func (r *Reconciler) queueDeletedNode(
	ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	stage.QueueIncidents(ctx, r.client, e.Object.GetName(), q)
}
