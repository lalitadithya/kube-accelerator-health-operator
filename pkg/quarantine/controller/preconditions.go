package controller

import (
	"context"

	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// checkPreconditions reports whether the pass goes on: the Incident is not deleted, and its response is not paused.
func checkPreconditions(ctx context.Context, incident *incidentv1alpha1.Incident) bool {
	logger := klog.FromContext(ctx)

	switch {
	case incident.DeletionTimestamp != nil:
		logger.V(2).Info("Skipped the pass: the Incident is deleted", "node", incidentv1alpha1.NodeName(&incident.Spec))
	case incident.Spec.ResponsePaused:
		logger.V(2).Info("Skipped the pass: the response is paused", "node", incidentv1alpha1.NodeName(&incident.Spec))
	default:
		return true
	}

	return false
}
