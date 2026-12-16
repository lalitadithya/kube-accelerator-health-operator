// Package controller is the controller of the quarantine stage. It applies the QuarantinePolicies to the nodes of the
// open Incidents, so that the nodes get no new workloads. It records each quarantine in the status of its Incident. It
// ports fault-quarantine of NVSentinel in Kubernetes mode.
package controller

import (
	"context"
	"errors"
	"slices"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "quarantine"

// viewChangedRequeue is the delay before the next pass, after another writer changed the Incident or replaced the Node
// during a pass.
const viewChangedRequeue = time.Second

// Reconciler reconciles the Incidents for the quarantine stage.
type Reconciler struct {
	store    datastore.IncidentStore
	nodes    *nodeClient
	ruleSets *ruleset.Evaluator[quarantineRuleSet]
	breakers []namedBreaker
}

// NewReconciler returns a Reconciler for the Incidents of store. It reads the Nodes from reader, the cache of the
// manager, and from the API server with nodes where the cache can lag. It patches the Nodes with nodes, and applies
// the rule sets of policies.
func NewReconciler(store datastore.IncidentStore, reader client.Reader, nodes typedcorev1.NodeInterface,
	policies *Policies) *Reconciler {
	return &Reconciler{
		store:    store,
		nodes:    &nodeClient{nodes: nodes, cache: reader},
		ruleSets: policies.ruleSets,
		breakers: policies.breakers,
	}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with each store. A new Node can need a quarantine. A Node that lost a part of a quarantine
// needs a repair. A deleted Node lets a deleted Incident go. These Node events queue the Incident of the node. The
// condition Revalidated is in the Incident, so the source of the store also queues the release. The controller reads
// the QuarantinePolicies only when it starts.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode,
			UpdateFunc: queueChangedNode,
			DeleteFunc: queueDeletedNode,
		}).
		Complete(r)
}

// Reconcile quarantines the node of one Incident.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	return stage.ReconcileIncident(ctx, r.store, req.Name, r.pass)
}

// pass runs a pass for the Incident. When another writer changed the Incident or the Node during the pass, the pass
// runs again soon.
func (r *Reconciler) pass(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	err := r.quarantineIncident(ctx, incident)
	if apierrors.IsConflict(err) || errors.Is(err, ErrNodeReplaced) {
		klog.FromContext(ctx).V(4).Info("The Incident or the Node changed during the pass", "error", err)

		return reconcile.Result{RequeueAfter: viewChangedRequeue}, nil
	}

	return reconcile.Result{}, err
}

// queueDeletedNode queues the Incident of a deleted Node: a deleted Incident with no Node needs no finalizer.
func queueDeletedNode(
	_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	q.Add(stage.IncidentRequest(e.Object.GetName()))
}

// queueChangedNode queues the Incident of a Node that lost a part of a quarantine: its cordon, a taint or the value of
// a taint, or a label or the value of a label. The pass applies such a part again. It also queues the Incident of a
// Node that someone created again with the same name: a relist delivers it as an update.
func queueChangedNode(
	_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	oldNode, oldOK := e.ObjectOld.(*v1.Node)
	newNode, newOK := e.ObjectNew.(*v1.Node)

	if !oldOK || !newOK || stage.NodeReplaced(e) ||
		(oldNode.Spec.Unschedulable && !newNode.Spec.Unschedulable) ||
		lostTaint(oldNode, newNode) || lostLabel(oldNode, newNode) {
		q.Add(stage.IncidentRequest(e.ObjectNew.GetName()))
	}
}

// lostTaint reports whether newNode lacks a taint of oldNode with its key, its effect and its value.
func lostTaint(oldNode, newNode *v1.Node) bool {
	return slices.ContainsFunc(oldNode.Spec.Taints, func(old v1.Taint) bool {
		return !slices.ContainsFunc(newNode.Spec.Taints, func(t v1.Taint) bool {
			return t.Key == old.Key && t.Effect == old.Effect && t.Value == old.Value
		})
	})
}

// lostLabel reports whether newNode lacks a label of oldNode, or has it with another value.
func lostLabel(oldNode, newNode *v1.Node) bool {
	for key, value := range oldNode.Labels {
		if newValue, found := newNode.Labels[key]; !found || newValue != value {
			return true
		}
	}

	return false
}
