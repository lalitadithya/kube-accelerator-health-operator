// Package controller is the controller of the quarantine stage. It applies the QuarantinePolicies to the nodes of the
// open Incidents, so that the nodes get no new workloads. It records each quarantine in the status of its Incident. It
// ports fault-quarantine of NVSentinel in Kubernetes mode.
package controller

import (
	"context"
	"errors"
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
	remediationevaluator "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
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
	tests    *remediationevaluator.Tests
	// validations reads the ValidationRequests from the cache of the manager. apiReader reads them from the API server,
	// because the cache can lag.
	validations client.Reader
	apiReader   client.Reader
}

// NewReconciler returns a Reconciler for the Incidents of store. It reads the Nodes and the ValidationRequests from
// reader, the cache of the manager. Where the cache can lag, it reads from the API server: the Nodes with nodes, and
// the ValidationRequests with apiReader. It patches the Nodes with nodes, and applies the rule sets of policies.
func NewReconciler(store datastore.IncidentStore, reader, apiReader client.Reader, nodes typedcorev1.NodeInterface,
	policies *Policies) *Reconciler {
	return &Reconciler{
		store:       store,
		nodes:       &nodeClient{nodes: nodes, cache: reader},
		ruleSets:    policies.ruleSets,
		breakers:    policies.breakers,
		tests:       policies.tests,
		validations: reader,
		apiReader:   apiReader,
	}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with each store. A new Node can need a quarantine. A deleted Node, or a Node that lost its
// cordon or a taint, can end a quarantine. These Node events queue the Incident of the node. A change of a
// ValidationRequest can release the nodes that it targets. The controller reads the QuarantinePolicies only when it
// starts.
func (r *Reconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager) error {
	if err := stage.IndexValidationRequestsByNode(ctx, mgr.GetFieldIndexer()); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode,
			UpdateFunc: queueChangedNode,
			DeleteFunc: queueDeletedNode,
		}).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestsFromMapFunc(queueValidatedNodes)).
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

// queueDeletedNode queues the Incident of a deleted Node: the quarantine of the node ends.
func queueDeletedNode(
	_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	q.Add(stage.IncidentRequest(e.Object.GetName()))
}

// queueChangedNode queues the Incident of a Node that lost its cordon or a taint, which can end its quarantine. It also
// queues the Incident of a Node that someone created again with the same name: a relist delivers it as an update.
func queueChangedNode(
	_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	oldNode, oldOK := e.ObjectOld.(*v1.Node)
	newNode, newOK := e.ObjectNew.(*v1.Node)

	if !oldOK || !newOK || stage.NodeReplaced(e) ||
		(oldNode.Spec.Unschedulable && !newNode.Spec.Unschedulable) || lostTaint(oldNode, newNode) {
		q.Add(stage.IncidentRequest(e.ObjectNew.GetName()))
	}
}
