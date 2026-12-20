package stage

import (
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// IncidentRequest returns the reconcile request of the Incident of a node, which has the name of the node.
func IncidentRequest(node string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Name: node}}
}

// QueueNewNode queues the Incident of a Node that the watch adds after the start, because the Incident can wait for it.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.setupNodeTriggers
func QueueNewNode(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if !e.IsInInitialList {
		q.Add(IncidentRequest(e.Object.GetName()))
	}
}

// DeviceNames names the devices of a partial drain for a message, such as "GPU gpu-0, GPU gpu-1".
func DeviceNames(devices []v1alpha1.EntitySelector) string {
	names := make([]string, 0, len(devices))
	for _, device := range devices {
		names = append(names, device.Kind+" "+device.Match)
	}

	return strings.Join(names, ", ")
}
