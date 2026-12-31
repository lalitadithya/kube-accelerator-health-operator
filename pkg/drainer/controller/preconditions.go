package controller

import (
	"context"

	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// checkPreconditions reports if the reconcile goes on: no delete, no pause, Quarantined Succeeded at the generation.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.drainNode
// NVSentinel: store-client/pkg/datastore/nodestore.go: QuarantineStatus.ActiveFor
func checkPreconditions(ctx context.Context, incident *incidentv1alpha1.Incident) bool {
	logger := klog.FromContext(ctx)
	nodeName := incident.Spec.NodeMeta.Name

	switch {
	case incident.DeletionTimestamp != nil:
		logger.V(2).Info("Skipped the reconcile: the Incident is deleted", "node", nodeName)
	case incident.Spec.ResponsePaused:
		logger.V(2).Info("Skipped the reconcile: the response is paused", "node", nodeName)
	case !stage.Reports(incident, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded):
		logger.V(2).Info("Skipped the reconcile: the condition Quarantined is not Succeeded at the generation of the "+
			"Incident",
			"node", nodeName)
	default:
		return true
	}

	return false
}
