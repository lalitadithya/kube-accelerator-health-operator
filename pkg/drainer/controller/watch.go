package controller

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// drainOfPod returns the request of the Incident of the node of a pod while the drain of the node runs.
func (r *Reconciler) drainOfPod(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*v1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}

	incident, err := r.getIncident(ctx, pod.Spec.NodeName)
	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to read the Incident of the node of a pod", "node",
			pod.Spec.NodeName)

		return []reconcile.Request{stage.IncidentRequest(pod.Spec.NodeName)}
	}

	if incident == nil || unmetPrerequisite(incident) != "" ||
		v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionDrained) != v1alpha1.ReasonInProgress {
		return nil
	}

	return []reconcile.Request{stage.IncidentRequest(pod.Spec.NodeName)}
}
