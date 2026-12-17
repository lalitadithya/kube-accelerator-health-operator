// Package gang implements the gang controller of the lifecycle stage. It
// ports the gang controller of the preflight of NVSentinel. The full
// controller finds the gang of each pod that the preflight webhook prepared,
// with the gang discovery of the LifecyclePolicies. It writes the peers to the
// ConfigMap of the gang. Then a test such as an all-reduce can run across the
// pods of a workload. This scaffold only logs the gang pods.
package gang

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "gang"

// Reconciler reconciles the pods of the gangs.
type Reconciler struct {
	client client.Client
}

// NewReconciler returns a Reconciler that reads the pods with c.
func NewReconciler(c client.Client) *Reconciler {
	return &Reconciler{client: c}
}

// SetupWithManager registers the controller with mgr. Only a gang pod that
// gets an IP, or a new IP, queues a request.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController.SetupWithManager
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&corev1.Pod{}).
		WithEventFilter(podIPChangedPredicate()).
		Complete(r)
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

			// Queue only a gang pod that has an IP.
			return hasGangConfigVolume(pod) && pod.Status.PodIP != ""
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

			return hasGangConfigVolume(newPod) &&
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

// hasGangConfigVolume reports whether the webhook added the gang volume to the pod.
// NVSentinel: preflight/pkg/controller/gang_controller.go: hasGangConfigVolume
func hasGangConfigVolume(pod *corev1.Pod) bool {
	for _, vol := range pod.Spec.Volumes {
		if vol.Name == GangConfigVolumeName {
			return true
		}
	}

	return false
}

// Reconcile reads one gang pod. It registers no peer yet.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	pod := &corev1.Pod{}
	if err := r.client.Get(ctx, req.NamespacedName, pod); err != nil {
		// The logger of the request already names the Pod.
		logger.V(4).Info("No Pod", "error", err)

		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	logger.V(2).Info("Reconciling gang Pod", "node", pod.Spec.NodeName, "podIP", pod.Status.PodIP,
		"schedulingGroup", pod.Spec.SchedulingGroup)

	return reconcile.Result{}, nil
}
