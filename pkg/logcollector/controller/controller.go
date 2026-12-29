package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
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
const Name = "logcollector"

// eventReason is the reason of the `Warning` Event of a failed pass of the controller.
const eventReason = "LogCollectorPassFailed"

// The condition of the stage, and the reasons of its states: the terminal state and the work.
const (
	// conditionType is the condition of the stage.
	conditionType = incidentv1alpha1.ConditionLogCollected
	// reasonSucceeded is the terminal state: the pod ended or timed out, the API server refused it, or no rule is on.
	reasonSucceeded = incidentv1alpha1.ReasonSucceeded
	// reasonRunning is the state while the pod of the plan runs.
	reasonRunning = incidentv1alpha1.ReasonInProgress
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

// NewReconciler returns a Reconciler with the manager client kubeClient, policies, the pod, namespace and passiveClock.
func NewReconciler(
	kubeClient client.Client,
	policies *pipelinepolicy.Policies,
	pod *corev1.Pod,
	namespace string,
	passiveClock clock.PassiveClock,
) *Reconciler {
	return &Reconciler{
		client:    kubeClient,
		policies:  policies,
		pod:       pod,
		namespace: namespace,
		clock:     passiveClock,
	}
}

// SetupWithManager registers the controller with mgr, and watches Incidents, its pods and lock wakes after the load.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	withEvents := incidentevent.Wrap(eventReason, mgr.GetCache(), mgr.GetEventRecorder(Name), r)
	traced := stage.TracedStage(Name, conditionType, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&incidentv1alpha1.Incident{}, builder.WithPredicates(stage.InputsChanged(logCollectionInputsDiffer))).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(incidentOfPod)).
		WatchesRawSource(breaker.WaitForLoad()).
		WatchesRawSource(incidentlock.Wakes(Name)).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile runs a pass on the cached Incident: the preconditions, a plan for a changed generation, apply, one write.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.createRequest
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

	if !checkPreconditions(ctx, incident) {
		return reconcile.Result{}, nil
	}

	plan, observedGeneration := storedPlan(incident)
	planPolicy := storedPolicy(incident)

	if observedGeneration != incident.Generation {
		ctx = tracing.Step(ctx, tracing.StepDecide)

		newPlan, policy, err := r.plan(ctx, &incident.Spec)
		if err != nil {
			planErr := fmt.Errorf("failed to plan the log collection: %w", err)

			return r.failPass(ctx, incident, "Cannot plan the log collection: "+err.Error(), planErr)
		}

		plan, planPolicy = newPlan, policy
	}

	tripped, err := breaker.Tripped(planPolicy)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the circuit breakers: %w", err)
	}

	endedWhileTripped := tripped && stage.Reports(incident, conditionType, reasonSucceeded)
	if endedWhileTripped {
		klog.FromContext(ctx).V(2).Info(
			"Paused the pass: the log collection ended, and a circuit breaker of the policy is TRIPPED",
			"node", incidentv1alpha1.NodeName(&incident.Spec),
			"policy", planPolicy)

		return reconcile.Result{}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition := logCollectedCondition(incident, reasonRunning, breaker.WaitMessage)

	var (
		requeueAfter time.Duration
		applyErr     error
	)

	if !tripped {
		condition, requeueAfter, applyErr = r.apply(ctx, incident, plan)
	}

	if applyErr != nil {
		applyErr = fmt.Errorf("failed to apply the log collection plan: %w", applyErr)
	}

	tracing.EndStep(ctx, applyErr)

	quietStart := !tripped && applyErr == nil && condition.Reason == reasonRunning &&
		!stage.Reports(incident, conditionType, reasonRunning)
	if quietStart {
		klog.FromContext(ctx).V(4).Info("Wrote nothing: the pod of the log collection runs, and its end writes the status",
			"node", incidentv1alpha1.NodeName(&incident.Spec))

		return reconcile.Result{RequeueAfter: requeueAfter}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	reply, err := r.persist(ctx, incident, plan, planPolicy, incident.Generation, condition)
	if err != nil {
		return reconcile.Result{}, errors.Join(fmt.Errorf("failed to persist the log collection: %w", err), applyErr)
	}

	incidentlock.Record(reply)

	return reconcile.Result{RequeueAfter: requeueAfter}, applyErr
}

// failPass writes the error of a pass into LogCollected with the stored section, and returns the error for a retry.
func (r *Reconciler) failPass(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	message string,
	passErr error,
) (reconcile.Result, error) {
	tracing.EndStep(ctx, passErr)

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	plan, observedGeneration := storedPlan(incident)
	failed := stage.ErrorCondition(incident, logCollectedCondition(incident, reasonRunning, message))

	reply, err := r.persist(ctx, incident, plan, storedPolicy(incident), observedGeneration, failed)
	if err != nil {
		return reconcile.Result{}, errors.Join(fmt.Errorf("failed to record the error of the pass: %w", err), passErr)
	}

	incidentlock.Record(reply)

	return reconcile.Result{}, passErr
}

// storedPlan returns the plan in the log collection section of incident and the generation of the section, or nil, 0.
func storedPlan(incident *incidentv1alpha1.Incident) (*incidentv1alpha1.LogCollectionPlan, int64) {
	if logCollection := incident.Status.LogCollection; logCollection != nil {
		return logCollection.Plan, logCollection.ObservedGeneration
	}

	return nil, 0
}

// storedPolicy returns the policy in the log collection section of incident, or "".
func storedPolicy(incident *incidentv1alpha1.Incident) string {
	if logCollection := incident.Status.LogCollection; logCollection != nil {
		return logCollection.Policy
	}

	return ""
}

// logCollectedCondition returns the condition LogCollected with reason and message: True for success, else False.
func logCollectedCondition(incident *incidentv1alpha1.Incident, reason, message string) metav1.Condition {
	status := metav1.ConditionFalse
	if reason == reasonSucceeded {
		status = metav1.ConditionTrue
	}

	return incidentv1alpha1.StageCondition(incident, conditionType, status, reason, message)
}

// persist writes plan and its policy at generation, or no section at 0, and the condition, when one changed.
func (r *Reconciler) persist(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.LogCollectionPlan,
	policy string,
	generation int64,
	condition metav1.Condition,
) (*unstructured.Unstructured, error) {
	_, observedGeneration := storedPlan(incident)

	condition.ObservedGeneration = incident.Generation

	unchanged := observedGeneration == generation && !stage.ConditionChanged(incident, condition)
	if unchanged {
		return nil, nil
	}

	status := &incidentv1alpha1.IncidentStatus{}

	planStored := generation != 0
	if planStored {
		status.LogCollection = &incidentv1alpha1.LogCollectionStatus{
			Plan:               plan,
			ObservedGeneration: generation,
			Policy:             policy,
		}
	}

	reply, err := stage.Record(ctx, r.client, incident, Name, status, condition)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the log collection section: %w", err)
	}

	return reply, nil
}
