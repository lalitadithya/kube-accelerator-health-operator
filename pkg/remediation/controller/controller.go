package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentevent"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "remediation"

// eventReason is the reason of the `Warning` Event of a failed pass of the controller.
const eventReason = "RemediationPassFailed"

// The condition of the stage, and the reasons of its states: the terminal states and the work.
const (
	// conditionType is the condition of the stage.
	conditionType = incidentv1alpha1.ConditionRemediated
	// reasonSucceeded is the terminal state of success: each ladder ended at a passed Validate or at an Escalate.
	reasonSucceeded = incidentv1alpha1.ReasonSucceeded
	// reasonFailed is the terminal state of failure: a ladder failed at its end, or at an Escalate after a failed test.
	reasonFailed = incidentv1alpha1.ReasonFailed
	// reasonRunning is the state while a request, a cool-down, a validation or an escalation runs.
	reasonRunning = incidentv1alpha1.ReasonInProgress
)

// init adds 0 for each reason of the stage to the counter of the transitions of the stages.
func init() {
	stage.RegisterTransitions(Name, conditionType, reasonSucceeded, reasonFailed, reasonRunning)
}

// Reconciler reconciles the Incidents for the remediation stage, which also validates the remediated entities.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: FaultRemediationReconciler
type Reconciler struct {
	// client reads the Incidents, Nodes and requests from the cache, and writes the stage, the requests and each CoolOff.
	client client.Client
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
	policies *pipelinepolicy.Policies,
	coolDown time.Duration,
	priority []string,
	passiveClock clock.PassiveClock,
) *Reconciler {
	return &Reconciler{
		client:   kubeClient,
		policies: policies,
		coolDown: coolDown,
		priority: priority,
		clock:    passiveClock,
	}
}

// SetupWithManager registers the controller with mgr, with the watches after the load, and the series of its actions.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.WatchNodeStore
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	registerRequestEnds(r.priority)

	withEvents := incidentevent.Wrap(eventReason, mgr.GetCache(), mgr.GetEventRecorder(Name), r)
	traced := stage.TracedStage(Name, conditionType, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&incidentv1alpha1.Incident{}, builder.WithPredicates(stage.InputsChanged(remediationInputsDiffer))).
		Watches(
			&incidentv1alpha1.RemediationRequest{},
			handler.EnqueueRequestsFromMapFunc(incidentOfRequest),
			builder.WithPredicates(predicate.Funcs{UpdateFunc: countEnd}),
		).
		Watches(&incidentv1alpha1.ValidationRequest{}, handler.EnqueueRequestsFromMapFunc(incidentOfRequest)).
		WatchesRawSource(breaker.WaitForLoad()).
		WatchesRawSource(incidentlock.Wakes(Name)).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile runs a pass on the cached Incident: the preconditions, a plan for a changed generation, apply, one write.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.remediateNode
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &incidentv1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the Incident: %w", err))
	}

	if !incidentlock.TryLock(ctx, Name, incident) {
		return reconcile.Result{RequeueAfter: incidentlock.RequeueDelay}, nil
	}

	defer incidentlock.Unlock(incident)

	ctx = tracing.Step(ctx, tracing.StepPreconditions)

	goOn, newWork := checkPreconditions(ctx, incident)
	if !goOn {
		return reconcile.Result{}, nil
	}

	oldPlan, observedGeneration := storedPlan(incident)
	generationChanged := observedGeneration != incident.Generation

	ctx = tracing.Step(ctx, tracing.StepDecide)

	newPlan, newPolicy, enabled, err := r.plan(ctx, &incident.Spec, oldPlan, generationChanged, newWork)
	if err != nil {
		planErr := fmt.Errorf("failed to plan the remediation: %w", err)

		return r.failPass(ctx, incident, "Cannot plan the remediation: "+err.Error(), planErr)
	}

	noPlan := newPlan == nil && oldPlan == nil
	if !enabled || noPlan {
		return reconcile.Result{}, nil
	}

	planPolicy := storedPolicy(incident)
	if newPolicy != "" {
		planPolicy = newPolicy
	}

	tripped, err := breaker.Tripped(planPolicy)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the circuit breakers: %w", err)
	}

	endedWhileTripped := tripped && stage.Reports(incident, conditionType, reasonSucceeded, reasonFailed)
	if endedWhileTripped {
		klog.FromContext(ctx).V(2).Info(
			"Paused the pass: the remediation ended, and a circuit breaker of the policy is TRIPPED",
			"node", incidentv1alpha1.NodeName(&incident.Spec),
			"policy", planPolicy)

		return reconcile.Result{}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition := remediatedCondition(incident, reasonRunning, breaker.WaitMessage)
	previous := oldPlan != nil

	var (
		requests     []incidentv1alpha1.StageRequest
		requeueAfter time.Duration
	)

	if !tripped {
		condition, requests, previous, requeueAfter, err = r.apply(ctx, incident, newPlan)
		if err != nil {
			applyErr := fmt.Errorf("failed to apply the remediation plan: %w", err)

			return r.failPass(ctx, incident, "Cannot apply the remediation plan: "+err.Error(), applyErr)
		}
	}

	plan, generation := newPlan, incident.Generation
	if previous {
		plan, generation, generationChanged, planPolicy = oldPlan, observedGeneration, false, storedPolicy(incident)
	}

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	reply, err := r.persist(ctx, incident, plan, planPolicy, generation, condition, requests, generationChanged)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to persist the remediation: %w", err)
	}

	incidentlock.Record(reply)

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// failPass writes the error of a pass into Remediated with the stored section, and returns the error for a retry.
func (r *Reconciler) failPass(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	message string,
	passErr error,
) (reconcile.Result, error) {
	tracing.EndStep(ctx, passErr)

	failed := stage.ErrorCondition(incident, remediatedCondition(incident, reasonRunning, message))
	if !stage.ConditionChanged(incident, failed) {
		return reconcile.Result{}, passErr
	}

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	section := &incidentv1alpha1.IncidentStatus{Remediation: incident.Status.Remediation.DeepCopy()}

	reply, err := stage.Record(ctx, r.client, incident, Name, section, failed)
	if err != nil {
		return reconcile.Result{}, errors.Join(fmt.Errorf("failed to record the error of the pass: %w", err), passErr)
	}

	incidentlock.Record(reply)

	return reconcile.Result{}, passErr
}

// storedPlan returns the plan in the remediation section of incident and the generation of the section, or nil and 0.
func storedPlan(incident *incidentv1alpha1.Incident) (*incidentv1alpha1.RemediationPlan, int64) {
	if remediation := incident.Status.Remediation; remediation != nil {
		return remediation.Plan, remediation.ObservedGeneration
	}

	return nil, 0
}

// storedPolicy returns the policy in the remediation section of incident, or "".
func storedPolicy(incident *incidentv1alpha1.Incident) string {
	if remediation := incident.Status.Remediation; remediation != nil {
		return remediation.Policy
	}

	return ""
}

// remediatedCondition returns the condition Remediated with reason and message: True for success, else False.
func remediatedCondition(incident *incidentv1alpha1.Incident, reason, message string) metav1.Condition {
	status := metav1.ConditionFalse
	if reason == reasonSucceeded {
		status = metav1.ConditionTrue
	}

	return incidentv1alpha1.StageCondition(incident, conditionType, status, reason, message)
}

// persist writes the section and the condition on a change, except a step of a running ladder, and returns the reply.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordRemediation
func (r *Reconciler) persist(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.RemediationPlan,
	policy string,
	generation int64,
	condition metav1.Condition,
	requests []incidentv1alpha1.StageRequest,
	generationChanged bool,
) (*unstructured.Unstructured, error) {
	var stored []incidentv1alpha1.StageRequest
	if incident.Status.Remediation != nil {
		stored = incident.Status.Remediation.Requests
	}

	allRequests := stage.AddRequests(stored, requests)

	condition.ObservedGeneration = generation

	sameSection := !generationChanged && slices.Equal(allRequests, stored)
	unchanged := sameSection && !stage.ConditionChanged(incident, condition)

	foldedStep := sameSection && stepOfRunningLadder(incident, condition)
	if unchanged || foldedStep {
		return nil, nil
	}

	section := &incidentv1alpha1.IncidentStatus{
		Remediation: &incidentv1alpha1.RemediationStatus{
			Plan:               plan,
			ObservedGeneration: generation,
			Policy:             policy,
			Requests:           allRequests,
		},
	}

	reply, err := stage.Record(ctx, r.client, incident, Name, section, condition)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the remediation section: %w", err)
	}

	return reply, nil
}

// stepOfRunningLadder reports whether condition and the stored Remediated are steps of the ladders at one generation.
func stepOfRunningLadder(incident *incidentv1alpha1.Incident, condition metav1.Condition) bool {
	current := meta.FindStatusCondition(incident.Status.Conditions, conditionType)
	if current == nil {
		return false
	}

	bothRun := condition.Reason == reasonRunning && current.Reason == reasonRunning
	noBreakerWait := condition.Message != breaker.WaitMessage && current.Message != breaker.WaitMessage

	return bothRun && noBreakerWait && current.ObservedGeneration == condition.ObservedGeneration
}
