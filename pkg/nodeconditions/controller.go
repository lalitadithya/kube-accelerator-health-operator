package nodeconditions

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "node-conditions"

// Reconciler applies the failures of the Incidents to the conditions of their Nodes.
type Reconciler struct {
	// client reads the Incidents and the Nodes from the cache, and applies the conditions and the finalizer.
	client client.Client
	// live reads the metadata of the Nodes from the API server, before each removal of the finalizer.
	live client.Reader
	// clock gives the times of the conditions.
	clock clock.PassiveClock
}

// NewReconciler returns a Reconciler with the cache and write client c, the API server reader live and the clock clk.
func NewReconciler(c client.Client, live client.Reader, clk clock.PassiveClock) *Reconciler {
	return &Reconciler{client: c, live: live, clock: clk}
}

// SetupWithManager registers the controller with mgr, whose cache must transform the Nodes with [TransformNode].
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&corev1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode,
			UpdateFunc: queueChangedNode,
			DeleteFunc: queueDeletedNode,
		}).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
}

// Reconcile runs one pass on the Incident of req, with the steps 1, 2 and 4 of package stage.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.updateNodeConditions
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	proceed, finalizer, err := r.checkPreconditions(ctx, incident)
	if !proceed {
		if finalizer != controllerutil.ContainsFinalizer(incident, v1alpha1.NodeConditionsFinalizer) {
			return reconcile.Result{}, r.persistFinalizer(ctx, incident, finalizer)
		}

		return reconcile.Result{}, err
	}

	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, err
	}

	if err := r.execute(ctx, decision); err != nil {
		return reconcile.Result{}, err
	}

	return reconcile.Result{}, nil
}

// persistFinalizer adds the finalizer of the controller to the Incident, or removes it, with a server-side apply.
func (r *Reconciler) persistFinalizer(ctx context.Context, incident *v1alpha1.Incident, finalizer bool) error {
	metadata := map[string]any{"name": incident.Name, "uid": string(incident.UID)}
	action, done := "remove the finalizer from", "Removed the finalizer: the Node has no condition of the Incident"

	if finalizer {
		metadata["finalizers"] = []any{v1alpha1.NodeConditionsFinalizer}
		action, done = "add the finalizer to", "Added the finalizer before the first condition of the Node"
	}

	gvk, err := apiutil.GVKForObject(incident, r.client.Scheme())
	if err != nil {
		return fmt.Errorf("failed to find the kind of Incident %s: %w", incident.Name, err)
	}

	apply := &unstructured.Unstructured{Object: map[string]any{"metadata": metadata}}
	apply.SetGroupVersionKind(gvk)

	err = r.client.Apply(ctx, client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner(Name))
	if !finalizer && (apierrors.IsConflict(err) || apierrors.IsNotFound(err)) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to %s Incident %s: %w", action, incident.Name, err)
	}

	klog.FromContext(ctx).V(2).Info(done, "node", incident.Name)

	return nil
}

// TransformNode keeps only the identity of a Node and the conditions and the managed fields entries of the controller.
// NVSentinel: fault-quarantine/pkg/nodecache/nodecache.go: Keys.Transform
func TransformNode(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return cache.TransformStripManagedFields()(obj)
	}

	kept := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: node.Name, UID: node.UID, ResourceVersion: node.ResourceVersion,
	}}

	for _, entry := range node.ManagedFields {
		if entry.Manager == Name {
			kept.ManagedFields = append(kept.ManagedFields, metav1.ManagedFieldsEntry{
				Manager: entry.Manager, Operation: entry.Operation, APIVersion: entry.APIVersion,
				Subresource: entry.Subresource,
			})
		}
	}

	kept.Status.Conditions = ownConditions(node.Status.Conditions)

	return kept, nil
}

// queueChangedNode queues the Incident of a Node whose conditions or managed fields of the controller change.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
func queueChangedNode(
	_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	oldNode, oldOK := e.ObjectOld.(*corev1.Node)
	newNode, newOK := e.ObjectNew.(*corev1.Node)

	if !oldOK || !newOK || ownsConditions(oldNode) != ownsConditions(newNode) ||
		!sameConditions(ownConditions(oldNode.Status.Conditions), ownConditions(newNode.Status.Conditions)) {
		q.Add(stage.IncidentRequest(e.ObjectNew.GetName()))
	}
}

// queueDeletedNode queues the Incident of a deleted Node: a deleted Incident with no Node needs no finalizer.
func queueDeletedNode(
	_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	q.Add(stage.IncidentRequest(e.Object.GetName()))
}
