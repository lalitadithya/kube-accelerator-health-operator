// Package stage holds the code that the controllers of the pipeline share: the reconcile of an Incident, the watch
// handlers of the Nodes, and the index of the ValidationRequests by node.
package stage

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
)

// ValidationRequestNodeField indexes the ValidationRequests by the names of the nodes that they target.
const ValidationRequestNodeField = ".spec.targets.name"

// IndexValidationRequestsByNode registers the index ValidationRequestNodeField with indexer. The quarantine stage reads
// the validation session of a node with it. The lifecycle stage reads the requests that share a node with it.
func IndexValidationRequestsByNode(ctx context.Context, indexer client.FieldIndexer) error {
	if err := indexer.IndexField(ctx, &v1alpha1.ValidationRequest{}, ValidationRequestNodeField,
		func(obj client.Object) []string {
			return obj.(*v1alpha1.ValidationRequest).TargetNodeNames()
		}); err != nil {
		return fmt.Errorf("failed to index the ValidationRequests by node: %w", err)
	}

	return nil
}

// IncidentRequest returns the reconcile request of the Incident of a node. The router names the Incident of a node
// after the node.
func IncidentRequest(node string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Name: node}}
}

// QueueNewNode queues the Incident of a Node that the watch adds after the start: it can be the node of an Incident
// that no pass could act on yet.
func QueueNewNode(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if !e.IsInInitialList {
		q.Add(IncidentRequest(e.Object.GetName()))
	}
}

// NodeReplaced reports whether the update e is of a Node that someone created again with the same name. A relist
// delivers such a Node as an update.
func NodeReplaced(e event.UpdateEvent) bool {
	return e.ObjectOld.GetUID() != e.ObjectNew.GetUID()
}

// ReconcileIncident reads the Incident named name from store, and runs the pass of a stage on it. An Incident that is
// gone needs no pass.
func ReconcileIncident(ctx context.Context, store datastore.IncidentStore, name string,
	pass func(context.Context, *v1alpha1.Incident) (reconcile.Result, error)) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	incident, err := store.Get(ctx, name)
	if err != nil {
		return reconcile.Result{}, err
	}

	// The logger of the request already names the Incident.
	if incident == nil {
		logger.V(4).Info("No Incident")

		return reconcile.Result{}, nil
	}

	logger.V(4).Info("Reconciling Incident", "generation", incident.Generation, "entries", len(incident.Spec.Incidents))

	return pass(ctx, incident)
}
