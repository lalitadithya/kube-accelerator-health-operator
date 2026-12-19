// Package ttl is the TTL controller of the Incidents. It runs in the controller-manager, as --controller=ttl, and only
// the replica that leads runs it.
// It deletes an Incident when one of these rules matches:
//
//  1. The Node with the name of the Incident does not exist.
//  2. The Incident has a node UID, and the Node has another UID: a new Node with the same name replaced the Node.
//  3. The failures of the Incident are resolved, and no quarantine holds its node.
//  4. The Incident is older than the TTL, whatever its status says.
//
// The controller has no custom resource of its own, and it writes no status. It only deletes, as the garbage collector
// of Kubernetes does. NVSentinel gets rules 1 and 2 from the Node as the owner of a NodeHealth object.
//
// The deletion of an Incident is the exit of the one-way flow from the Incident to the cluster. The quarantine stage
// lifts its quarantine before it removes its finalizer, and so does the node condition controller with its conditions.
// The garbage collector deletes the requests of the Incident. Only this controller ends an Incident after a change of
// the cluster, such as a deleted or a replaced Node. The stages do not make such decisions.
package ttl

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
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
	// client reads the Incidents and the metadata of the Nodes from the cache of the manager, and deletes the
	// Incidents.
	client client.Client
	// live reads the metadata of the Nodes from the API server. Step 2 confirms a match of rule 1 or 2 with it.
	live client.Reader
	// ttl is the age of an Incident for rule 4.
	ttl time.Duration
	// clock gives the time of rule 4. The specs give a fake clock.
	clock clock.PassiveClock
}

// NewReconciler returns a Reconciler that reads the cache and deletes with c, and reads the API server with live. ttl
// is the age of an Incident for rule 4, and clk gives the time.
func NewReconciler(c client.Client, live client.Reader, ttl time.Duration, clk clock.PassiveClock) *Reconciler {
	return &Reconciler{client: c, live: live, ttl: ttl, clock: clk}
}

// SetupWithManager registers the controller with mgr. Each change of an Incident queues the Incident. A Node that
// someone deletes, creates, or creates again with the same name queues the Incident with its name: rule 1 or 2 can then
// match. The cache of the manager holds only the metadata of the Nodes.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := serveStateMetrics(mgr); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&corev1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode,
			UpdateFunc: queueReplacedNode,
			DeleteFunc: queueDeletedNode,
		}, builder.OnlyMetadata).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
}

// Reconcile runs one pass on the Incident of req, in the five steps of package stage.
// NVSentinel: janitor/pkg/ttl/nodehealth.go: nodeHealthReconciler.Reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	// Step 1: check the preconditions.
	if !r.checkPreconditions(ctx, incident) {
		return reconcile.Result{}, nil
	}

	// Step 2: make the decision.
	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 3: the controller records no decision. It has no custom resource of its own, and it writes no status.

	// Step 4: execute the decision.
	requeueAfter, err := r.execute(ctx, incident, decision)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 5: the controller records no condition.

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// checkPreconditions is step 1. It reports whether the pass goes on to step 2. A deleted Incident needs no pass: it
// waits for the finalizers of the quarantine stage and of the node condition controller. The step writes nothing.
// NVSentinel: janitor/pkg/ttl/ttl.go: skipEarly
func (r *Reconciler) checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) bool {
	if incident.DeletionTimestamp == nil {
		return true
	}

	klog.FromContext(ctx).V(2).Info("Skipped the pass: a prerequisite is not met", "node", incident.Name,
		"why", "the Incident is deleted")

	return false
}

// queueReplacedNode queues the Incident of a Node that someone created again with the same name: rule 2 can match. A
// relist delivers such a Node as an update.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.nodeTriggers
func queueReplacedNode(
	_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	if e.ObjectOld.GetUID() != e.ObjectNew.GetUID() {
		q.Add(stage.IncidentRequest(e.ObjectNew.GetName()))
	}
}

// queueDeletedNode queues the Incident of a deleted Node: rule 1 can match.
func queueDeletedNode(
	_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	q.Add(stage.IncidentRequest(e.Object.GetName()))
}
