package controller

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// incidentOfNode returns the requests of the Incidents of a Node, from the index of their nodeMeta.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
func (r *Reconciler) incidentOfNode(ctx context.Context, node client.Object) []reconcile.Request {
	return stage.IncidentRequests(ctx, r.client, node.GetName())
}
