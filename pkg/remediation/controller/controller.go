package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/events"
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// init adds 0 for each reason of the stage to the counter of the transitions of the stages.
func init() {
	stage.RegisterTransitions(
		sharedtypes.RemediationController,
		conditionType,
		incidentv1alpha1.ReasonSucceeded,
		incidentv1alpha1.ReasonFailed,
		incidentv1alpha1.ReasonStarted,
		incidentv1alpha1.ReasonInProgress,
	)
}

// Reconciler reconciles the Incidents for the remediation stage, which also validates the remediated entities.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: FaultRemediationReconciler
type Reconciler struct {
	// client reads the Incidents, Nodes and requests from the cache, and writes the stage, the requests and each CoolOff.
	client client.Client
	// apiReader reads a request of an old step from the API server when its cancel does not find it in the cache.
	apiReader client.Reader
	// policies are the PipelinePolicies that the controller-manager read at its start.
	policies *pipelinepolicy.Policies
	// coolDown is the longest wait for the impacts of an entity to resolve after the success of its RemediationRequest.
	coolDown time.Duration
	// priority is the order of the recovery actions in a merged ladder; the other actions follow by name.
	priority []string
	// clock gives the time of the cool-downs.
	clock clock.PassiveClock
}

// NewReconciler returns the Reconciler of the remediation stage, with policies.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: NewFaultRemediationReconciler
func NewReconciler(
	kubeClient client.Client,
	apiReader client.Reader,
	policies *pipelinepolicy.Policies,
	coolDown time.Duration,
	priority []string,
	passiveClock clock.PassiveClock,
) *Reconciler {
	return &Reconciler{
		client:    kubeClient,
		apiReader: apiReader,
		policies:  policies,
		coolDown:  coolDown,
		priority:  priority,
		clock:     passiveClock,
	}
}

// SetupWithManager registers the controller with mgr, with the watches after the load, and the series of its actions.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.WatchNodeStore
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	registerRequestEnds(r.priority)

	withEvents := events.Wrap(
		eventReason,
		&incidentv1alpha1.Incident{},
		mgr.GetCache(),
		mgr.GetEventRecorder(sharedtypes.RemediationController),
		r,
	)
	traced := stage.TracedStage(sharedtypes.RemediationController, conditionType, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(sharedtypes.RemediationController).
		For(&incidentv1alpha1.Incident{}, builder.WithPredicates(stage.InputsChanged(remediationInputsDiffer))).
		Watches(
			&incidentv1alpha1.RemediationRequest{},
			handler.EnqueueRequestsFromMapFunc(incidentOfRequest),
			builder.WithPredicates(predicate.Funcs{UpdateFunc: countEnd}),
		).
		Watches(&incidentv1alpha1.ValidationRequest{}, handler.EnqueueRequestsFromMapFunc(incidentOfRequest)).
		WatchesRawSource(breaker.WaitForLoad()).
		WatchesRawSource(incidentlock.Wakes(sharedtypes.RemediationController)).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile reconciles the cached Incident: the preconditions, a plan when stage.PlansAgain, apply, and one write.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.remediateNode
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &incidentv1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the Incident: %w", err))
	}

	locked, refusal, err := incidentlock.TryLock(ctx, sharedtypes.RemediationController, incident)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to lock the Incident: %w", err)
	}

	if !locked {
		return refusal, nil
	}

	defer incidentlock.Unlock(incident)

	ctx = tracing.Step(ctx, tracing.StepPreconditions)

	goOn, newWork := checkPreconditions(ctx, incident)
	if !goOn {
		return reconcile.Result{}, nil
	}

	oldPlan := storedPlan(incident)
	planAgain := stage.PlansAgain(incident, conditionType, oldPlan != nil)

	ctx = tracing.Step(ctx, tracing.StepDecide)

	newPlan, newRule, enabled, err := r.plan(ctx, &incident.Spec, oldPlan, planAgain, newWork)
	if err != nil {
		planErr := fmt.Errorf("failed to plan the remediation: %w", err)

		return r.failReconcile(ctx, incident, "Cannot plan the remediation: "+err.Error(), planErr)
	}

	noPlan := newPlan == nil && oldPlan == nil
	if !enabled || noPlan {
		return reconcile.Result{}, nil
	}

	planRule := storedRule(incident)
	if newRule != "" {
		planRule = newRule
	}

	stopped, err := breaker.Stops(ctx, planRule, incident.Spec.NodeMeta.Name)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the circuit breaker of the rule: %w", err)
	}

	if stopped {
		return reconcile.Result{}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition, requests, previous, requeueAfter, err := r.apply(ctx, incident, newPlan)
	if err != nil {
		applyErr := fmt.Errorf("failed to apply the remediation plan: %w", err)

		return r.failReconcile(ctx, incident, "Cannot apply the remediation plan: "+err.Error(), applyErr)
	}

	plan, generation := newPlan, incident.Generation
	if previous {
		plan, generation, planRule = oldPlan, stage.PlanGeneration(incident, conditionType), storedRule(incident)
	}

	condition.ObservedGeneration = generation

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	reply, err := r.persist(ctx, incident, plan, planRule, condition, requests)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to persist the remediation: %w", err)
	}

	incidentlock.Record(reply)

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// failReconcile writes the error of a reconcile into Remediated with the stored status, at the generation of its plan.
func (r *Reconciler) failReconcile(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	message string,
	reconcileErr error,
) (reconcile.Result, error) {
	tracing.EndStep(ctx, reconcileErr)

	failed := stage.ErrorCondition(
		incident,
		incidentv1alpha1.StageCondition(incident, conditionType, incidentv1alpha1.ReasonInProgress, message),
	)

	if !stage.ConditionChanged(incident, failed) {
		return reconcile.Result{}, reconcileErr
	}

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	status := &incidentv1alpha1.IncidentStatus{Remediation: incident.Status.Remediation.DeepCopy()}

	reply, err := stage.Record(ctx, r.client, incident, sharedtypes.RemediationController, status, failed)
	if err != nil {
		return reconcile.Result{}, errors.Join(
			fmt.Errorf("failed to record the error of the reconcile: %w", err),
			reconcileErr,
		)
	}

	incidentlock.Record(reply)

	return reconcile.Result{}, reconcileErr
}

// storedPlan returns the plan in the remediation status of incident, or nil.
func storedPlan(incident *incidentv1alpha1.Incident) *incidentv1alpha1.RemediationPlan {
	if remediation := incident.Status.Remediation; remediation != nil {
		return remediation.Plan
	}

	return nil
}

// storedRule returns the rule in the remediation status of incident, or "".
func storedRule(incident *incidentv1alpha1.Incident) string {
	if remediation := incident.Status.Remediation; remediation != nil {
		return remediation.Rule
	}

	return ""
}

// persist writes the status and the condition on a change, except a step of a running ladder, and returns the reply.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordRemediation
func (r *Reconciler) persist(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.RemediationPlan,
	rule string,
	condition metav1.Condition,
	requests []incidentv1alpha1.StageRequest,
) (*unstructured.Unstructured, error) {
	var stored []incidentv1alpha1.StageRequest
	if incident.Status.Remediation != nil {
		stored = incident.Status.Remediation.Requests
	}

	status := &incidentv1alpha1.RemediationStatus{
		Plan:     plan,
		Rule:     rule,
		Requests: stage.AddRequests(stored, requests),
	}

	sameStatus := apiequality.Semantic.DeepEqual(status, incident.Status.Remediation)
	unchanged := sameStatus && !stage.ConditionChanged(incident, condition)

	foldedStep := sameStatus && stepOfRunningLadder(incident, condition)
	if unchanged || foldedStep {
		return nil, nil
	}

	incidentStatus := &incidentv1alpha1.IncidentStatus{Remediation: status}

	reply, err := stage.Record(ctx, r.client, incident, sharedtypes.RemediationController, incidentStatus, condition)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the remediation status: %w", err)
	}

	return reply, nil
}

// stepOfRunningLadder reports whether condition and the stored Remediated are steps of the ladders at one generation.
func stepOfRunningLadder(incident *incidentv1alpha1.Incident, condition metav1.Condition) bool {
	current := meta.FindStatusCondition(incident.Status.Conditions, conditionType)
	if current == nil {
		return false
	}

	bothRun := condition.Reason == incidentv1alpha1.ReasonInProgress && current.Reason == incidentv1alpha1.ReasonInProgress

	return bothRun && current.ObservedGeneration == condition.ObservedGeneration
}
