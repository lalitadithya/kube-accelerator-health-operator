package controller

import (
	"context"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// incidentOfNode returns the requests of the Incidents of a Node, from the index of their nodeMeta.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
func (r *Reconciler) incidentOfNode(ctx context.Context, node client.Object) []reconcile.Request {
	return stage.IncidentRequests(ctx, r.client, node.GetName())
}

// quarantineInputsDiffer reports whether two versions of an Incident differ in a field that the quarantine reads.
func quarantineInputsDiffer(oldIncident, newIncident *incidentv1alpha1.Incident) bool {
	conditionsChanged := stage.ConditionsDiffer(
		oldIncident,
		newIncident,
		conditionType,
		incidentv1alpha1.ConditionRemediated,
	)
	sectionChanged := !apiequality.Semantic.DeepEqual(oldIncident.Status.Quarantine, newIncident.Status.Quarantine)

	return stage.GenerationOrDeleteDiffers(oldIncident, newIncident) || conditionsChanged || sectionChanged
}
