package controller

import (
	"context"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// incidentOfPod returns the request of the Incident of the node of a pod, when the cache has that Incident.
func (r *Reconciler) incidentOfPod(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*v1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}

	err := r.client.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, &v1alpha1.Incident{})
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to read the Incident of the node of a pod", "node",
			pod.Spec.NodeName)
	}

	return []reconcile.Request{stage.IncidentRequest(pod.Spec.NodeName)}
}
