package controller

import (
	"context"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// checkPreconditions reports whether the pass goes on: the Incident is not deleted. The stage has no previous stage.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.startPass
func checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) bool {
	if incident.DeletionTimestamp != nil {
		klog.FromContext(ctx).V(2).Info("Skipped the pass: the Incident is deleted", "node", incident.Name)

		return false
	}

	return true
}
