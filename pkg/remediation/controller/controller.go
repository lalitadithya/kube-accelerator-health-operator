package controller

import (
	"context"
	"fmt"
	"time"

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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/failevent"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentlock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/validationrequests"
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
	// client reads the Incidents, the Nodes and the requests from the cache, and writes the stage and each CoolOff.
	client client.Client
	// policies are the PipelinePolicies that the controller-manager read at its start.
	policies *pipelinepolicy.Policies
	// tests are the tests of the revalidation section of each rule that turns the validation on, by rule name.
	tests map[string][]string
	// remediationRequests creates the RemediationRequests.
	remediationRequests *remediationrequests.Client
	// validationRequests creates the ValidationRequests.
	validationRequests *validationrequests.Client
	// coolDown is the longest wait for the impacts of an entity to resolve after the success of its RemediationRequest.
	coolDown time.Duration
	// priority is the order of the recovery actions in a merged ladder; the other actions follow by name.
	priority []string
	// clock gives the time of the cool-downs.
	clock clock.PassiveClock
}

// NewReconciler returns the Reconciler of the remediation stage, with the tests of each rule of policies.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: NewFaultRemediationReconciler
func NewReconciler(
	kubeClient client.Client,
	policies *pipelinepolicy.Policies,
	remediationRequests *remediationrequests.Client,
	validationRequests *validationrequests.Client,
	coolDown time.Duration,
	priority []string,
	passiveClock clock.PassiveClock,
) *Reconciler {
	tests := map[string][]string{}

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Revalidation) {
		if !rule.Section.Enabled {
			continue
		}

		for _, test := range rule.Section.Tests {
			tests[rule.Name] = append(tests[rule.Name], test.Name)
		}
	}

	return &Reconciler{
		client:              kubeClient,
		policies:            policies,
		tests:               tests,
		remediationRequests: remediationRequests,
		validationRequests:  validationRequests,
		coolDown:            coolDown,
		priority:            priority,
		clock:               passiveClock,
	}
}

// SetupWithManager registers the controller with mgr: it watches the Incidents and their requests after the load.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.WatchNodeStore
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	withEvents := failevent.Wrap(eventReason, mgr.GetCache(), mgr.GetEventRecorder(Name), r)
	traced := stage.TracedStage(Name, conditionType, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&incidentv1alpha1.Incident{}).
		Watches(
			&incidentv1alpha1.RemediationRequest{},
			handler.EnqueueRequestsFromMapFunc(incidentOfRequest),
			builder.WithPredicates(predicate.Funcs{UpdateFunc: countEnd}),
		).
		Watches(&incidentv1alpha1.ValidationRequest{}, handler.EnqueueRequestsFromMapFunc(incidentOfRequest)).
		WatchesRawSource(breaker.WaitForLoad()).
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

	if !incidentlock.TryLock(ctx, incident) {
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
		return reconcile.Result{}, fmt.Errorf("failed to plan the remediation: %w", err)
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
			return reconcile.Result{}, fmt.Errorf("failed to apply the remediation plan: %w", err)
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

// persist writes plan, policy, condition, generation and the stored and new requests when one changed, and the reply.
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

	unchanged := !generationChanged && !stage.ConditionChanged(incident, condition) && len(allRequests) == len(stored)
	if unchanged {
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
