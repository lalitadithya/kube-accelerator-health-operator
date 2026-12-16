// Package newnode implements the new node controller of the lifecycle stage.
// It ports the node-validation controller of the lifecycle-manager of
// NVSentinel. The full controller puts the nodes that join the cluster into
// batches, and creates a ValidationRequest for each batch. This scaffold only
// logs the Nodes that join the cluster.
package newnode

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "newnode"

// Reconciler reconciles the Nodes that join the cluster.
type Reconciler struct {
	client client.Client
}

// NewReconciler returns a Reconciler that reads the Nodes with c.
func NewReconciler(c client.Client) *Reconciler {
	return &Reconciler{client: c}
}

// SetupWithManager registers the controller with mgr. Only a Node that the
// watch adds after the start queues a request. The Nodes of the initial list,
// and the changes of the Nodes, queue nothing.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&corev1.Node{}, builder.WithPredicates(newNodes())).
		Complete(r)
}

// newNodes selects the Nodes that the watch adds after the start.
func newNodes() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return !e.IsInInitialList },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// Reconcile reads one Node. It creates no ValidationRequest yet.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	node := &corev1.Node{}
	if err := r.client.Get(ctx, req.NamespacedName, node); err != nil {
		// The logger of the request already names the Node.
		logger.V(4).Info("No Node", "error", err)

		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	logger.V(2).Info("Reconciling new Node", "created", node.CreationTimestamp.Time, "unschedulable",
		node.Spec.Unschedulable)

	return reconcile.Result{}, nil
}
