package gang

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "gang"

// Reconciler reconciles the pods of the gangs.
type Reconciler struct {
	// client reads the pods.
	client client.Client
}

// NewReconciler returns a Reconciler that reads the pods with c.
func NewReconciler(c client.Client) *Reconciler {
	return &Reconciler{client: c}
}

// SetupWithManager registers the controller with mgr, for the gang pods that get an IP or a new IP.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController.SetupWithManager
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&corev1.Pod{}).
		WithEventFilter(podIPChangedPredicate()).
		Complete(r); err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// podIPChangedPredicate returns a predicate that selects the gang pods whose IP changes.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController.podIPChangedPredicate
func podIPChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pod, ok := e.Object.(*corev1.Pod)
			if !ok {
				return false
			}

			return cache.HasGangConfigVolume(pod) && pod.Status.PodIP != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, ok := e.ObjectOld.(*corev1.Pod)
			if !ok {
				return false
			}

			newPod, ok := e.ObjectNew.(*corev1.Pod)
			if !ok {
				return false
			}

			return cache.HasGangConfigVolume(newPod) &&
				oldPod.Status.PodIP != newPod.Status.PodIP &&
				newPod.Status.PodIP != ""
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return false
		},
		GenericFunc: func(_ event.GenericEvent) bool {
			return false
		},
	}
}

// Reconcile reads one gang pod. It registers no peer yet.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	pod := &corev1.Pod{}
	if err := r.client.Get(ctx, req.NamespacedName, pod); err != nil {
		logger.V(4).Info("No Pod", "error", err)

		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the Pod: %w", err))
	}

	logger.V(2).Info("Reconciling gang Pod", "node", pod.Spec.NodeName, "podIP", pod.Status.PodIP)

	return reconcile.Result{}, nil
}
