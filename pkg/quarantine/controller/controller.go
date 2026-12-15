// Package controller implements the controller of the quarantine stage. It
// keeps the nodes of the open Incidents from accepting new workloads, as the
// QuarantinePolicies say, and records each quarantine in the status of its
// Incident. It is the fault-quarantine of NVSentinel, in its Kubernetes mode.
package controller

import (
	"context"
	"errors"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/evaluator"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "quarantine"

// viewChangedRequeue is the delay before the next pass of an Incident that changed during a pass, or whose Node someone
// created again.
const viewChangedRequeue = time.Second

// Reconciler reconciles the Incidents for the quarantine stage.
type Reconciler struct {
	store        datastore.IncidentStore
	nodes        *nodeClient
	ruleSetEvals []evaluator.RuleSetEvaluatorIface
	rulesets     rulesetsConfig
	breakers     []namedBreaker

	taintUpdateMu sync.Mutex // Protects taint priority updates
	labelUpdateMu sync.Mutex // Protects label priority updates
}

// NewReconciler returns a Reconciler that reads the Incidents from store and
// the Nodes from reader, the cache of the manager, patches the Nodes with
// nodes, and applies the rule sets of policies.
func NewReconciler(
	store datastore.IncidentStore, reader client.Reader, nodes typedcorev1.NodeInterface, policies *Policies,
) *Reconciler {
	return &Reconciler{
		store:        store,
		nodes:        &nodeClient{nodes: nodes, cache: reader},
		ruleSetEvals: policies.ruleSetEvals,
		rulesets:     policies.rulesets,
		breakers:     policies.breakers,
	}
}

// SetupWithManager registers the controller with mgr. The Incidents come from
// the source of the store, so the controller works the same with every store.
// A new Node can be the node of an Incident that no pass could quarantine yet,
// and a Node that lost its cordon or a taint can be the node of a quarantine
// that someone else ended. The controller does not watch the
// QuarantinePolicies: it reads them when it starts.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1.Node{}, handler.Funcs{
			CreateFunc: queueNewNode,
			UpdateFunc: queueChangedNode,
		}).
		Complete(r)
}

// Reconcile quarantines the node of one Incident.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	incident, err := r.store.Get(ctx, req.Name)
	if err != nil {
		return reconcile.Result{}, err
	}

	// The logger of the request already names the Incident.
	if incident == nil {
		logger.V(4).Info("No Incident")

		return reconcile.Result{}, nil
	}

	logger.V(4).Info("Reconciling Incident", "generation", incident.Generation, "entries", len(incident.Spec.Incidents))

	err = r.quarantineIncident(ctx, incident)
	if apierrors.IsConflict(err) || errors.Is(err, ErrNodeReplaced) {
		logger.V(4).Info("The Incident or the Node changed during the pass", "error", err)

		return reconcile.Result{RequeueAfter: viewChangedRequeue}, nil
	}

	return reconcile.Result{}, err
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

// queueChangedNode queues the Incident of a Node that someone created again
// with the same name, which a relist delivers as an update, and of a Node that
// lost its cordon or a taint, which can end its quarantine.
func queueChangedNode(
	_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	oldNode, oldOK := e.ObjectOld.(*v1.Node)
	newNode, newOK := e.ObjectNew.(*v1.Node)

	if !oldOK || !newOK || oldNode.UID != newNode.UID ||
		(oldNode.Spec.Unschedulable && !newNode.Spec.Unschedulable) || lostTaint(oldNode, newNode) {
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: e.ObjectNew.GetName()}})
	}
}
