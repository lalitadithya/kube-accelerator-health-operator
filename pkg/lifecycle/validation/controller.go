// Package validation implements the validation controller of the lifecycle
// stage. It will run the tests of the ValidationRequests on their targets, and
// record their outcome, as the validation controller of the lifecycle-manager
// of NVSentinel does. This scaffold only logs the ValidationRequests that it
// reconciles.
package validation

import (
	"context"

	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "validation"

// Reconciler reconciles the ValidationRequests.
type Reconciler struct {
	client client.Client
}

// NewReconciler returns a Reconciler that reads the ValidationRequests with c.
func NewReconciler(c client.Client) *Reconciler {
	return &Reconciler{client: c}
}

// SetupWithManager registers the controller with mgr.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.ValidationRequest{}).
		Complete(r)
}

// Reconcile reads one ValidationRequest. It runs no test yet.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	request := &v1alpha1.ValidationRequest{}
	if err := r.client.Get(ctx, req.NamespacedName, request); err != nil {
		// The logger of the request already names the ValidationRequest.
		logger.V(4).Info("No ValidationRequest", "error", err)

		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	logger.V(2).Info("Reconciling ValidationRequest", "generation", request.Generation, "trigger",
		request.Spec.Trigger, "targets", len(request.Spec.Targets), "tests", request.Spec.Tests, "phase",
		request.Status.Phase)

	return reconcile.Result{}, nil
}
