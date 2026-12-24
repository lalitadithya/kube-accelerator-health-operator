package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/failevent"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentlock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "quarantine"

// eventReason is the reason of the `Warning` Event of a failed pass of the controller.
const eventReason = "QuarantinePassFailed"

// The condition of the stage, and the reasons of its states: the terminal states and the work.
const (
	// conditionType is the condition of the stage.
	conditionType = incidentv1alpha1.ConditionQuarantined
	// reasonSucceeded is the state of a quarantined node: Quarantine, or Unquarantine that waits for the remediation.
	reasonSucceeded = incidentv1alpha1.ReasonSucceeded
	// reasonUnquarantined is the terminal state of Unquarantine, and the stop state: the stage lifted the plan.
	reasonUnquarantined = incidentv1alpha1.ReasonUnquarantined
	// reasonRunning is the state while a new quarantine waits for a circuit breaker.
	reasonRunning = incidentv1alpha1.ReasonInProgress
)

// init adds 0 for each reason of the stage to the counter of the transitions of the stages.
func init() {
	stage.RegisterTransitions(Name, conditionType, reasonSucceeded, reasonUnquarantined, reasonRunning)
}

// Reconciler reconciles the Incidents for the quarantine stage.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler
type Reconciler struct {
	// client reads the Incidents and the Nodes from the cache of the manager, and writes the status of the stage.
	client client.Client
	// nodes patches the Nodes.
	nodes typedcorev1.NodeInterface
	// policies are the PipelinePolicies that the controller-manager read at its start.
	policies *pipelinepolicy.Policies
	// breakers are the circuit breakers of the policies.
	breakers CircuitBreakers
	// nodeKeys are the Node keys that the cache of the manager keeps, for the labels of the plans.
	nodeKeys nodecache.Keys
}

// NewReconciler returns a Reconciler with the manager client, the Node client, the policies and the breakers.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: NewReconciler
func NewReconciler(
	kubeClient client.Client,
	nodes typedcorev1.NodeInterface,
	policies *pipelinepolicy.Policies,
	breakers CircuitBreakers,
) *Reconciler {
	return &Reconciler{
		client:   kubeClient,
		nodes:    nodes,
		policies: policies,
		breakers: breakers,
		nodeKeys: healthcache.NodeKeys(policies),
	}
}

// SetupWithManager registers the controller with mgr: it watches the Incidents and their Nodes.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.setupNodeTriggers
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	withEvents := failevent.Wrap(eventReason, mgr.GetCache(), mgr.GetEventRecorder(Name), r)
	traced := stage.TracedStage(Name, conditionType, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&incidentv1alpha1.Incident{}).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.incidentOfNode)).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile runs a pass on the cached Incident: the preconditions, a plan for a changed generation, apply, one write.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &incidentv1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the Incident: %w", err))
	}

	if !incidentlock.TryLock(ctx, incident) {
		return reconcile.Result{RequeueAfter: incidentlock.RequeueDelay}, nil
	}

	defer incidentlock.Unlock(incident)

	ctx = tracing.Step(ctx, tracing.StepPreconditions)

	if !checkPreconditions(ctx, incident) {
		return reconcile.Result{}, nil
	}

	oldPlan, observedGeneration := storedPlan(incident)
	newPlan := oldPlan

	if observedGeneration != incident.Generation {
		ctx = tracing.Step(ctx, tracing.StepDecide)

		plan, enabled, err := r.plan(ctx, &incident.Spec)
		if err != nil {
			return reconcile.Result{}, fmt.Errorf(
				"failed to plan the quarantine of node %s: %w",
				incidentv1alpha1.NodeName(&incident.Spec),
				err,
			)
		}

		if !enabled {
			return reconcile.Result{}, nil
		}

		newPlan = plan
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition, previous, err := r.apply(ctx, incident, newPlan)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to apply the plan: %w", err)
	}

	recorded, generation := newPlan, incident.Generation
	if previous {
		recorded, generation = oldPlan, observedGeneration
	}

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	reply, err := r.persist(ctx, incident, recorded, generation, condition)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to record the plan: %w", err)
	}

	incidentlock.Record(reply)

	return reconcile.Result{}, nil
}

// storedPlan returns the plan in the quarantine section of incident and the generation of the section, or nil and 0.
func storedPlan(incident *incidentv1alpha1.Incident) (*incidentv1alpha1.QuarantinePlan, int64) {
	if quarantine := incident.Status.Quarantine; quarantine != nil {
		return quarantine.Plan, quarantine.ObservedGeneration
	}

	return nil, 0
}

// quarantinedCondition returns the condition Quarantined with reason and message: True for success, else False.
func quarantinedCondition(incident *incidentv1alpha1.Incident, reason, message string) metav1.Condition {
	status := metav1.ConditionFalse
	if reason == reasonSucceeded {
		status = metav1.ConditionTrue
	}

	return incidentv1alpha1.StageCondition(incident, conditionType, status, reason, message)
}

// persist writes plan, the condition and generation when one changed, and returns the reply, or nil with no write.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordQuarantine
func (r *Reconciler) persist(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.QuarantinePlan,
	generation int64,
	condition metav1.Condition,
) (*unstructured.Unstructured, error) {
	_, observedGeneration := storedPlan(incident)
	condition.ObservedGeneration = generation

	nothingChanged := generation == observedGeneration && !stage.ConditionChanged(incident, condition)
	if nothingChanged {
		return nil, nil
	}

	status := &incidentv1alpha1.IncidentStatus{
		Quarantine: &incidentv1alpha1.QuarantineStatus{
			Plan:               plan,
			ObservedGeneration: generation,
		},
	}

	reply, err := stage.Record(ctx, r.client, incident, Name, status, condition)
	if err != nil {
		return nil, fmt.Errorf("failed to record the quarantine section: %w", err)
	}

	return reply, nil
}
