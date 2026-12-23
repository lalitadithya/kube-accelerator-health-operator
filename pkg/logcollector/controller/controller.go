package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/failevent"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentlock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "logcollector"

// eventReason is the reason of the `Warning` Event of a failed pass of the controller.
const eventReason = "LogCollectorPassFailed"

// The condition of the stage, and the reasons of its states: the terminal state and the work.
const (
	// conditionType is the condition of the stage.
	conditionType = v1alpha1.ConditionLogCollected
	// reasonSucceeded is the terminal state: the pod of the plan ended, timed out or was refused, or no rule is on.
	reasonSucceeded = v1alpha1.ReasonSucceeded
	// reasonRunning is the state while the pod of the plan runs.
	reasonRunning = v1alpha1.ReasonInProgress
)

// init adds 0 for each reason of the stage to the counter of the transitions of the stages.
func init() {
	stage.RegisterTransitions(Name, conditionType, reasonSucceeded, reasonRunning)
}

// Reconciler reconciles the Incidents for the log collection stage.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: FaultRemediationReconciler
type Reconciler struct {
	// client reads the Incidents, the Nodes and the pods from the cache, and writes the status and the pods.
	client client.Client
	// policies are the PipelinePolicies that the controller-manager read at its start.
	policies *pipelinepolicy.Policies
	// pod is the pod of the pod file, which apply copies for each log collection.
	pod *corev1.Pod
	// namespace is the namespace of the pods.
	namespace string
	// clock gives the time of the deadlines of the pods.
	clock clock.PassiveClock
}

// NewReconciler returns a Reconciler with the manager client c, the policies, the pod of the file, its namespace, clk.
func NewReconciler(c client.Client, policies *pipelinepolicy.Policies, pod *corev1.Pod, namespace string,
	clk clock.PassiveClock) *Reconciler {
	return &Reconciler{client: c, policies: policies, pod: pod, namespace: namespace, clock: clk}
}

// SetupWithManager registers the controller with mgr: it watches the Incidents and the log collector pods.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(incidentOfPod)).
		Complete(stage.TracedStage(Name, conditionType, mgr.GetCache(),
			failevent.Wrap(eventReason, mgr.GetCache(), mgr.GetEventRecorder(Name), r))); err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile runs a pass on the cached Incident: the preconditions, a plan for a changed generation, apply, one write.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.createRequest
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}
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

	plan, observedGeneration := storedPlan(incident)

	if observedGeneration != incident.Generation {
		ctx = tracing.Step(ctx, tracing.StepDecide)

		newPlan, err := r.plan(ctx, &incident.Spec)
		if err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to plan the log collection: %w", err)
		}

		plan = newPlan
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition, requeueAfter, err := r.apply(ctx, incident, plan)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to apply the log collection plan: %w", err)
	}

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	reply, err := r.persist(ctx, incident, plan, condition)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to persist the log collection: %w", err)
	}

	incidentlock.Record(reply)

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// storedPlan returns the plan in the log collection section of incident and the generation of the section, or nil, 0.
func storedPlan(incident *v1alpha1.Incident) (*v1alpha1.LogCollectionPlan, int64) {
	if logCollection := incident.Status.LogCollection; logCollection != nil {
		return logCollection.Plan, logCollection.ObservedGeneration
	}

	return nil, 0
}

// logCollectedCondition returns the condition LogCollected with reason and message: True for success, else False.
func logCollectedCondition(incident *v1alpha1.Incident, reason, message string) metav1.Condition {
	status := metav1.ConditionFalse
	if reason == reasonSucceeded {
		status = metav1.ConditionTrue
	}

	return v1alpha1.StageCondition(incident, conditionType, status, reason, message)
}

// persist writes plan and the condition at the generation of incident when one changed, and returns the reply or nil.
func (r *Reconciler) persist(ctx context.Context, incident *v1alpha1.Incident, plan *v1alpha1.LogCollectionPlan,
	condition metav1.Condition) (*unstructured.Unstructured, error) {
	_, observedGeneration := storedPlan(incident)

	condition.ObservedGeneration = incident.Generation
	if observedGeneration == incident.Generation && !stage.ConditionChanged(incident, condition) {
		return nil, nil
	}

	reply, err := stage.Record(ctx, r.client, incident, Name, &v1alpha1.IncidentStatus{
		LogCollection: &v1alpha1.LogCollectionStatus{Plan: plan, ObservedGeneration: incident.Generation}}, condition)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the log collection section: %w", err)
	}

	return reply, nil
}
