package stage

import (
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
)

// IncidentRequests returns the reconcile requests of the Incidents of a node, from the index of their nodeMeta.
func IncidentRequests(ctx context.Context, reader client.Reader, nodeName string) []reconcile.Request {
	list := &incidentv1alpha1.IncidentList{}

	err := reader.List(
		ctx,
		list,
		client.MatchingFields{healthcache.IncidentNodeField: nodeName},
		client.UnsafeDisableDeepCopy,
	)
	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to list the Incidents of a node", "node", nodeName)

		return nil
	}

	requests := make([]reconcile.Request, 0, len(list.Items))
	for _, incident := range list.Items {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: incident.Name}})
	}

	return requests
}

// QueueIncidents adds to queue the reconcile request of each Incident of the node.
func QueueIncidents(
	ctx context.Context,
	reader client.Reader,
	nodeName string,
	queue workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	for _, request := range IncidentRequests(ctx, reader, nodeName) {
		queue.Add(request)
	}
}

// QueueNewNode returns the create handler that queues the Incidents of a Node that the watch adds after the start.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.setupNodeTriggers
func QueueNewNode(
	reader client.Reader,
) func(context.Context, event.CreateEvent, workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	return func(
		ctx context.Context,
		createEvent event.CreateEvent,
		queue workqueue.TypedRateLimitingInterface[reconcile.Request],
	) {
		if !createEvent.IsInInitialList {
			QueueIncidents(ctx, reader, createEvent.Object.GetName(), queue)
		}
	}
}

// DeviceNames names the devices of a partial drain for a message, such as "gpu gpu-0, gpu gpu-1".
func DeviceNames(devices []incidentv1alpha1.EntitySelector) string {
	names := make([]string, 0, len(devices))
	for _, device := range devices {
		names = append(names, device.Kind+" "+device.Match)
	}

	return strings.Join(names, ", ")
}
