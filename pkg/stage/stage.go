// Package stage holds the code that the controllers of the pipeline share. It has the reconcile of an Incident, the
// watch handlers of the Nodes, and the index of the ValidationRequests by node. It also has the name of the requests of
// an Incident, and the check of an Incident before the create of a request.
package stage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
)

// firstAttempt is the name suffix of the requests of the first step of a recovery ladder, as in the design document.
// The stages run only the first step yet.
const firstAttempt = "a1"

// QuarantineEnded is the cause in the message of a stage that stops because the quarantine of its node ended. The
// quarantine ends only when the quarantine stage releases the node.
const QuarantineEnded = "the quarantine of the node ended"

// ValidationRequestNodeField indexes the ValidationRequests by the names of the nodes that they target.
const ValidationRequestNodeField = ".spec.targets.name"

// IndexValidationRequestsByNode registers the index ValidationRequestNodeField with indexer. The lifecycle stage reads
// the requests that share a node with it.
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

// RequestName returns the name of the requests of the first step of the recovery ladder of the Incident named
// incident: its RemediationRequest and its ValidationRequest. The design document gives both the same name, because a
// remediation and its revalidation are one attempt. The name comes from the Incident only, so each pass finds the
// request of an earlier pass. A name of more than 253 characters gets a hash in place of its end (see boundName).
func RequestName(incident string) string {
	return boundName(incident+"-"+firstAttempt, validation.DNS1123SubdomainMaxLength)
}

// boundName returns name when it has at most limit characters. Else it cuts name, and adds a hash of the full name, so
// the result stays unique, deterministic and ends in an alphanumeric character.
func boundName(name string, limit int) string {
	if len(name) <= limit {
		return name
	}

	sum := sha256.Sum256([]byte(name))
	suffix := hex.EncodeToString(sum[:])[:8]
	prefix := strings.TrimRight(name[:limit-len(suffix)-1], "-_.")

	return prefix + "-" + suffix
}

// RecheckBeforeCreate reads the Incident again from store before the create of a request of the kind kind, as
// recheckBeforeCreate of fault-remediation. It returns false when the quarantine or the failures changed during the
// pass: the change queues the node, and the next pass checks again. The pass does not read the Node: the quarantine
// stage applies the quarantine again when someone else removes a part of it.
//
// It also returns false for an Incident with a deletion timestamp: the controllers of Kubernetes take no new action for
// an object that someone deletes. This covers the first create of a request, and the create of a request that is gone.
// Else the garbage collector deletes the requests of the Incident, and the stages create them again.
func RecheckBeforeCreate(ctx context.Context, store datastore.IncidentStore, incident *v1alpha1.Incident,
	kind string) (bool, error) {
	logger := klog.FromContext(ctx)

	cur, err := store.Get(ctx, incident.Name)
	if err != nil {
		return false, fmt.Errorf("failed to read the Incident %s again: %w", incident.Name, err)
	}

	// The API server sets the deletion timestamp with a new generation. A pass that reads the Incident after that sees
	// no change of the generation.
	if incident.DeletionTimestamp != nil || (cur != nil && cur.DeletionTimestamp != nil) {
		logger.V(2).Info("The Incident is being deleted; the stage creates no "+kind, "node", incident.Name)

		return false, nil
	}

	if incidentChanged(incident, cur) {
		logger.V(2).Info("The quarantine or the failures of the node changed during the pass; it waits with no "+
			kind, "node", incident.Name)

		return false, nil
	}

	return true, nil
}

// incidentChanged reports whether cur, the Incident that the cache of the store has now, differs from incident, the
// Incident of the pass. A change is an Incident that is gone or is another object, another generation, or a quarantine
// that no longer holds the node. The read of cur sees what the cache got during the pass, such as a failure that
// cleared. It ports viewChangedSince of fault-remediation.
func incidentChanged(incident, cur *v1alpha1.Incident) bool {
	return cur == nil || cur.UID != incident.UID || cur.Generation != incident.Generation ||
		!v1alpha1.QuarantineHolds(cur.Status.Conditions)
}
