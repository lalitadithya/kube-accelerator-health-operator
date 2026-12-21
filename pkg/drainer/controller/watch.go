package controller

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// incidentOfPod returns the requests of the Incidents of the node of a pod, from the index of their nodeMeta.
func (r *Reconciler) incidentOfPod(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*v1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}

	return stage.IncidentRequests(ctx, r.client, pod.Spec.NodeName)
}
