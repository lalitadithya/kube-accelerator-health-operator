package controller

// This file holds the watch handler of the drain stage for the pods that queue the Incident of a node.

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// drainOfPod returns the request of the Incident of the node of a pod while the drain of the node runs. A change of
// such a pod can end a step of the drain: the pod ends, its deletion completes, or new labels change its mode. The
// pods of the other nodes queue nothing. A pass whose prerequisites are not met only skips, so the handler checks
// them too.
func (r *Reconciler) drainOfPod(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*v1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}

	// A failed read queues the pass: the pass reads the Incident again, and returns the error.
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
