// Package nodeconditions is the node condition controller. It applies the failures of each Incident to conditions of
// the Node with the name of the Incident. It runs in the controller-manager, as --controller=nodeconditions, and only
// the replica that leads runs it. The incident service writes only the Incident, so a report costs no Node write.
//
// Each type of failure of the Incident, such as NodeFailed or DeviceDegraded, is one condition of the Node, with the
// same type. The condition is True while a failure of the type is open, and False after the reporters resolve the
// failures of the type. Its message names each impacted entity, with its reasons and the first action of its recovery
// ladder. The deletion of the Incident removes the conditions.
//
// The Incident is the source of truth, and the controller has no section and no condition in it. Each pass builds the
// conditions from the Incident and compares them with the Node. When someone changes or removes a condition, the next
// pass applies it again. Nothing reads the conditions back into the Incident: they are for people, dashboards and
// alerts.
//
// The controller ports the node conditions of the Kubernetes connector of the platform connectors of NVSentinel. The
// incident service already merges the reports into the Incident. Thus the controller never parses a message of a
// condition.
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

// Name is the name of the controller in the logs and the metrics. It is also the field manager of its writes: the
// conditions of the Nodes, and the finalizer of the Incidents.
const Name = "node-conditions"

// Reconciler applies the failures of the Incidents to the conditions of their Nodes.
type Reconciler struct {
	// client reads the Incidents and the Nodes from the cache of the manager. It applies the conditions and the
	// finalizer.
	client client.Client
	// live reads the metadata of the Nodes from the API server. A read confirms each removal of the finalizer.
	live client.Reader
	// clock gives the times of the conditions. The specs give a fake clock.
	clock clock.PassiveClock
}

// NewReconciler returns a Reconciler that reads the cache and writes with c, and reads the API server with live. clk
// gives the times of the conditions.
func NewReconciler(c client.Client, live client.Reader, clk clock.PassiveClock) *Reconciler {
	return &Reconciler{client: c, live: live, clock: clk}
}

// SetupWithManager registers the controller with mgr. Each change of an Incident queues the Incident. Some events of a
// Node queue the Incident with the name of the Node: a new Node, a deleted Node, and a change of the conditions of the
// controller. The cache of the manager must transform the Nodes with [TransformNode], so that it keeps only what the
// controller reads.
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

// Reconcile runs one pass on the Incident of req, in the five steps of package stage.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.updateNodeConditions
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	// Step 1: check the preconditions. A pass that stops can change the finalizer of the controller: the pass ends
	// with the write of the finalizer.
	proceed, finalizer, err := r.checkPreconditions(ctx, incident)
	if !proceed {
		if finalizer != controllerutil.ContainsFinalizer(incident, v1alpha1.NodeConditionsFinalizer) {
			return reconcile.Result{}, r.persistFinalizer(ctx, incident, finalizer)
		}

		return reconcile.Result{}, err
	}

	// Step 2: make the decision.
	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 3: the controller records no decision. It has no section in the Incident: the Node holds the conditions,
	// and the field manager of the controller owns them.

	// Step 4: execute the decision.
	if err := r.execute(ctx, decision); err != nil {
		return reconcile.Result{}, err
	}

	// Step 5: the controller records no condition.

	return reconcile.Result{}, nil
}

// persistFinalizer adds the finalizer of the controller to the Incident, or removes it, as step 1 decided. The write is
// a server-side apply of the field manager of the controller. The finalizers are a set, so the apply keeps the
// finalizers of the other writers. The apply has the UID of the Incident, so it never creates an Incident. A removal
// from an Incident that is gone, or that another Incident replaced, ends with no error.
func (r *Reconciler) persistFinalizer(ctx context.Context, incident *v1alpha1.Incident, finalizer bool) error {
	metadata := map[string]any{"name": incident.Name, "uid": string(incident.UID)}
	action, done := "remove the finalizer from", "Removed the finalizer: the Node has no condition of the Incident"

	if finalizer {
		metadata["finalizers"] = []any{v1alpha1.NodeConditionsFinalizer}
		action, done = "add the finalizer to", "Added the finalizer before the first condition of the Node"
	}

	// The scheme of the client gives the group of the Incidents: the group of the CRD, or of the apiserver.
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

// TransformNode is the transform of the Nodes in the cache of the controller. At 100,000 Nodes, the cache must stay
// small. Thus it keeps only what the controller reads: the name, the UID, the conditions of the types of the
// controller, and the managed fields entries of the controller, with no field list. The resourceVersion stays for the
// specs and the logs. Another object, such as the metadata of a Node, keeps no managed fields.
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

// queueChangedNode queues the Incident of a Node whose conditions of the controller changed, for example when someone
// removes one: the pass applies it again. It also queues the Incident of a Node that lost the managed fields of the
// controller, such as after the removal of the conditions. Thus a Node that someone created again with the same name
// gets a pass when the earlier Node had conditions of the controller. The UID alone queues nothing. A change of the
// other conditions, such as a heartbeat of the kubelet, queues nothing.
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
