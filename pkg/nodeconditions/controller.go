package nodeconditions

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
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

// removalCheckDelay is the wait after a pass removes the conditions, before the next pass reads their owners again.
const removalCheckDelay = time.Second

// Reconciler applies the failures of the Incidents to the conditions of their Nodes.
type Reconciler struct {
	// client reads the Incidents and the Nodes from the cache, and applies the conditions and the finalizer.
	client client.Client
	// live reads the metadata of the Nodes from the API server, for the conditions that the controller owns.
	live client.Reader
	// clock gives the times of the conditions.
	clock clock.PassiveClock
}

// NewReconciler returns a Reconciler with the cache and write client c, the API server reader live and the clock clk.
func NewReconciler(c client.Client, live client.Reader, clk clock.PassiveClock) *Reconciler {
	return &Reconciler{client: c, live: live, clock: clk}
}

// SetupWithManager registers the controller with mgr, whose cache must keep the conditions of the controller.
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

// Reconcile runs one pass on the Incident of req, with the steps 1, 2 and 4 of package stage.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.updateNodeConditions
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the Incident: %w", err))
	}

	proceed, finalizer, err := r.checkPreconditions(ctx, incident)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the preconditions: %w", err)
	}

	if !proceed {
		if finalizer == controllerutil.ContainsFinalizer(incident, v1alpha1.NodeConditionsFinalizer) {
			return reconcile.Result{}, nil
		}

		if err := r.persistFinalizer(ctx, incident, finalizer); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to write the finalizer: %w", err)
		}

		return reconcile.Result{}, nil
	}

	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to decide the conditions: %w", err)
	}

	if err := r.execute(ctx, decision); err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to execute the decision: %w", err)
	}

	if decision.node != "" && len(decision.wanted) == 0 {
		return reconcile.Result{RequeueAfter: removalCheckDelay}, nil
	}

	return reconcile.Result{}, nil
}

// persistFinalizer adds the finalizer of the controller to the Incident, or removes it, with a server-side apply.
func (r *Reconciler) persistFinalizer(ctx context.Context, incident *v1alpha1.Incident, finalizer bool) error {
	metadata := map[string]any{"name": incident.Name, "uid": string(incident.UID)}

	if finalizer {
		metadata["finalizers"] = []any{v1alpha1.NodeConditionsFinalizer}
	}

	gvk, err := apiutil.GVKForObject(incident, r.client.Scheme())
	if err != nil {
		return fmt.Errorf("failed to find the kind of Incident %s: %w", incident.Name, err)
	}

	apply := &unstructured.Unstructured{Object: map[string]any{"metadata": metadata}}
	apply.SetGroupVersionKind(gvk)

	err = r.client.Apply(ctx, client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner(Name))

	switch {
	case finalizer && err != nil:
		return fmt.Errorf("failed to add the finalizer to Incident %s: %w", incident.Name, err)
	case finalizer:
		klog.FromContext(ctx).V(2).Info("Added the finalizer before the first condition of the Node", "node",
			v1alpha1.NodeName(&incident.Spec))
	case apierrors.IsConflict(err) || apierrors.IsNotFound(err):
	case err != nil:
		return fmt.Errorf("failed to remove the finalizer from Incident %s: %w", incident.Name, err)
	default:
		klog.FromContext(ctx).V(2).Info("Removed the finalizer: the Node has no condition of the Incident", "node",
			v1alpha1.NodeName(&incident.Spec))
	}

	return nil
}

// queueChangedNode queues the Incidents of a Node whose conditions of the types of the controller change.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
func (r *Reconciler) queueChangedNode(
	ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	oldNode, oldOK := e.ObjectOld.(*corev1.Node)
	newNode, newOK := e.ObjectNew.(*corev1.Node)

	if !oldOK || !newOK ||
		!sameConditions(ownConditions(oldNode.Status.Conditions), ownConditions(newNode.Status.Conditions)) {
		stage.QueueIncidents(ctx, r.client, e.ObjectNew.GetName(), q)
	}
}

// queueDeletedNode queues the Incidents of a deleted Node: a deleted Incident with no Node needs no finalizer.
func (r *Reconciler) queueDeletedNode(
	ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	stage.QueueIncidents(ctx, r.client, e.Object.GetName(), q)
}
