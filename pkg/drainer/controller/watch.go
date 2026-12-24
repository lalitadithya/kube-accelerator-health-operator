package controller

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// incidentKind is the kind of the Incidents in the owner references, in each API group that serves them.
const incidentKind = "Incident"

// incidentOfPod returns the requests of the Incidents of the node of a pod, from the index of their nodeMeta.
func (r *Reconciler) incidentOfPod(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}

	return stage.IncidentRequests(ctx, r.client, pod.Spec.NodeName)
}

// incidentOfDrainRequest returns the request of the Incident that controls a DrainRequest.
func incidentOfDrainRequest(_ context.Context, obj client.Object) []reconcile.Request {
	owner := metav1.GetControllerOf(obj)
	if owner == nil || owner.Kind != incidentKind {
		return nil
	}

	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: owner.Name}}}
}
