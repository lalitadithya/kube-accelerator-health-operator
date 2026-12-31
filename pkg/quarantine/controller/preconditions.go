package controller

import (
	"context"

	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// checkPreconditions reports if the reconcile goes on: the Incident is not deleted, and its response is not paused.
func checkPreconditions(ctx context.Context, incident *incidentv1alpha1.Incident) bool {
	logger := klog.FromContext(ctx)

	switch {
	case incident.DeletionTimestamp != nil:
		logger.V(2).Info("Skipped the reconcile: the Incident is deleted", "node", incident.Spec.NodeMeta.Name)
	case incident.Spec.ResponsePaused:
		logger.V(2).Info("Skipped the reconcile: the response is paused", "node", incident.Spec.NodeMeta.Name)
	default:
		return true
	}

	return false
}
