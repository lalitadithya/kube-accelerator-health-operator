package controller

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentevent"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of the resolve.
const Name = "incident-controller"

// eventReason is the reason of the `Warning` Event of a failed pass of the controller.
const eventReason = "IncidentPassFailed"

// The steps of a pass, in the names of their spans: the actions of the six cases.
const (
	// stepRemoveConditions removes the conditions, the state label and the finalizer of a deleted Incident.
	stepRemoveConditions = "remove_conditions"
	// stepDeleteExpired deletes an Incident that a TTL rule matches.
	stepDeleteExpired = "delete_expired"
	// stepResolve resolves the open impacts with validation tests.
	stepResolve = "resolve"
	// stepEscalate applies the copies of the escalations.
	stepEscalate = "escalate"
	// stepSyncConditions applies the conditions of the entry types to the Node.
	stepSyncConditions = "sync_conditions"
	// stepSyncState applies or removes the state label of the Node.
	stepSyncState = "sync_state"
)

// Reconciler does the first case of an Incident: the undo, a TTL delete, the resolve, copies, conditions or state.
type Reconciler struct {
	// client reads the Incidents and the Nodes from the cache, writes the Incidents, and applies to the Nodes.
	client client.Client
	// apiReader reads the metadata of the Nodes from the API server: the managers of their fields.
	apiReader client.Reader
	// ttl is the time with no activity after which a TTL rule deletes an Incident.
	ttl time.Duration
	// clock gives the time of the TTL rule and of the conditions.
	clock clock.PassiveClock
	// agent is the agent of the copies as namespace/name: the service account of the controller, or empty with none.
	agent string
	// nodeConditions turns on the conditions of the entry types on the Nodes: case 5.
	nodeConditions bool
	// nodeStateLabel turns on the state label on the Nodes: case 6.
	nodeStateLabel bool
}

// NewReconciler returns a Reconciler with the clients, the TTL, the clock, the agent of copies and the Node writes.
func NewReconciler(
	kubeClient client.Client,
	apiReader client.Reader,
	ttl time.Duration,
	passiveClock clock.PassiveClock,
	agent string,
	nodeConditions bool,
	nodeStateLabel bool,
) *Reconciler {
	return &Reconciler{
		client:         kubeClient,
		apiReader:      apiReader,
		ttl:            ttl,
		clock:          passiveClock,
		agent:          agent,
		nodeConditions: nodeConditions,
		nodeStateLabel: nodeStateLabel,
	}
}

// SetupWithManager registers the controller with mgr: it watches the Incidents, the lock wakes and the Nodes to write.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	withEvents := incidentevent.Wrap(eventReason, mgr.GetCache(), mgr.GetEventRecorder(Name), r)
	traced := stage.Traced[incidentv1alpha1.Incident](Name, mgr.GetCache(), withEvents)

	controllerBuilder := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&incidentv1alpha1.Incident{}, builder.WithPredicates(stage.InputsChanged(incidentInputsDiffer))).
		WatchesRawSource(incidentlock.Wakes(Name))

	if r.nodeConditions || r.nodeStateLabel {
		controllerBuilder.Watches(&corev1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode(r.client),
			UpdateFunc: r.queueChangedNode,
		})
	}

	if err := controllerBuilder.Complete(traced); err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile runs one pass on the Incident of req: it does the first of the six cases that applies, and returns.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)
	incident := &incidentv1alpha1.Incident{}

	err := r.client.Get(ctx, req.NamespacedName, incident)
	if apierrors.IsNotFound(err) {
		deleteGauges(req.Name)

		if !incidentlock.Remove(req.Name) {
			logger.V(4).Info("Requeued the pass: another pass holds the lock of the deleted Incident",
				"node", req.Name)

			return reconcile.Result{RequeueAfter: incidentlock.RequeueDelay}, nil
		}

		return reconcile.Result{}, nil
	}

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to read the Incident: %w", err)
	}

	if !incidentlock.TryLock(ctx, Name, incident) {
		return reconcile.Result{RequeueAfter: incidentlock.RequeueDelay}, nil
	}

	defer incidentlock.Unlock(incident)

	setDrainStart(incident)
	setRemediationFailed(incident)

	if incident.DeletionTimestamp != nil {
		ctx = tracing.Step(ctx, stepRemoveConditions)

		result, reply, err := r.removeConditions(ctx, incident)
		incidentlock.Record(reply)

		return result, err
	}

	switch {
	case r.expired(ctx, incident):
		ctx = tracing.Step(ctx, stepDeleteExpired)

		return r.deleteExpired(ctx, incident)
	case r.resolvable(incident):
		ctx = tracing.Step(ctx, stepResolve)

		reply, err := r.resolve(ctx, incident)
		incidentlock.Record(reply)

		return reconcile.Result{}, err
	}

	copies, err := r.wantedCopies(incident)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to find the copies of the escalations: %w", err)
	}

	if copiesChanged(&incident.Spec, copies) {
		ctx = tracing.Step(ctx, stepEscalate)

		reply, err := r.escalate(ctx, incident, copies)
		incidentlock.Record(reply)

		return reconcile.Result{}, err
	}

	if !r.nodeConditions && !r.nodeStateLabel {
		return reconcile.Result{RequeueAfter: r.ttlWait(incident)}, nil
	}

	node, err := r.cachedNode(ctx, incidentv1alpha1.NodeName(&incident.Spec))
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to find the Node: %w", err)
	}

	switch {
	case node == nil:
		logger.V(2).Info("Skipped the conditions and the state: the cache has no Node of the Incident",
			"node", incident.Name)

		return reconcile.Result{RequeueAfter: r.ttlWait(incident)}, nil
	case incident.Spec.NodeMeta != nil && node.UID != incident.Spec.NodeMeta.UID:
		logger.V(2).Info("Skipped the conditions and the state: a new Node with the same name replaced the Node",
			"node", incident.Name)

		return reconcile.Result{RequeueAfter: r.ttlWait(incident)}, nil
	}

	if r.nodeConditions {
		setOpenFailureStart(incident, node)
	}

	ctx = tracing.Step(ctx, stepSyncConditions)

	result, reply, synced, err := r.syncConditions(ctx, incident, node)
	incidentlock.Record(reply)

	if !synced || !r.nodeStateLabel {
		return result, err
	}

	ctx = tracing.Step(ctx, stepSyncState)

	return r.syncState(ctx, incident, node)
}

// queueChangedNode queues the Incidents of a Node with a new state label, or with a new condition of an entry type.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.nodeTriggers
func (r *Reconciler) queueChangedNode(
	ctx context.Context,
	updateEvent event.UpdateEvent,
	queue workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	oldNode, oldOK := updateEvent.ObjectOld.(*corev1.Node)
	newNode, newOK := updateEvent.ObjectNew.(*corev1.Node)

	stateChanged := !oldOK || !newOK ||
		oldNode.Labels[incidentv1alpha1.NodeStateLabel] != newNode.Labels[incidentv1alpha1.NodeStateLabel]
	conditionsChanged := !sameConditions(
		ownConditions(oldNode.Status.Conditions),
		ownConditions(newNode.Status.Conditions),
	)

	if stateChanged || conditionsChanged {
		stage.QueueIncidents(ctx, r.client, updateEvent.ObjectNew.GetName(), queue)
	}
}

// incidentInputsDiffer reports whether two versions of an Incident differ in a field that a case of a pass reads.
func incidentInputsDiffer(oldIncident, newIncident *incidentv1alpha1.Incident) bool {
	finalizerChanged := !slices.Equal(oldIncident.Finalizers, newIncident.Finalizers)
	conditionsChanged := !apiequality.Semantic.DeepEqual(oldIncident.Status.Conditions, newIncident.Status.Conditions)
	requestsChanged := !apiequality.Semantic.DeepEqual(
		stageRequests(&oldIncident.Status),
		stageRequests(&newIncident.Status),
	)

	generationOrDeleteChanged := stage.GenerationOrDeleteDiffers(oldIncident, newIncident)

	return generationOrDeleteChanged || finalizerChanged || conditionsChanged || requestsChanged
}
