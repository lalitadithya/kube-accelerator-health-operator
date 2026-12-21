package controller

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// checkPreconditions reports whether the pass goes on: the Incident is not deleted, and its response is not paused.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.startPass
func checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) bool {
	switch {
	case incident.DeletionTimestamp != nil:
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the Incident is deleted", "node",
			v1alpha1.NodeName(&incident.Spec))
	case incident.Spec.ResponsePaused:
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the response is paused", "node",
			v1alpha1.NodeName(&incident.Spec))
	default:
		return true
	}

	return false
}
