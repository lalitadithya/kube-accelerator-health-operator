package controller

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// incidentOfPod returns the request of the Incident of the node of a log collector pod: the name of the node.
func incidentOfPod(_ context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}

	collectorOnNode := pod.Labels[incidentv1alpha1.LogCollectorLabel] == podLabelValue && pod.Spec.NodeName != ""
	if !collectorOnNode {
		return nil
	}

	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: pod.Spec.NodeName}}}
}
