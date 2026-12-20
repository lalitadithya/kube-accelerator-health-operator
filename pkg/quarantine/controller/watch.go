package controller

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// incidentOfNode returns the request of the Incident of a Node, when the cache has that Incident.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
func (r *Reconciler) incidentOfNode(ctx context.Context, obj client.Object) []reconcile.Request {
	err := r.client.Get(ctx, client.ObjectKey{Name: obj.GetName()}, &v1alpha1.Incident{})
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to read the Incident of a node", "node", obj.GetName())
	}

	return []reconcile.Request{stage.IncidentRequest(obj.GetName())}
}
