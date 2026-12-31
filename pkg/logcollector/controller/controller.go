package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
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
		sharedtypes.LogCollectorController,
		conditionType,
		incidentv1alpha1.ReasonSucceeded,
		incidentv1alpha1.ReasonInProgress,
	)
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
	withEvents := events.Wrap(
		eventReason,
		&incidentv1alpha1.Incident{},
		mgr.GetCache(),
		mgr.GetEventRecorder(sharedtypes.LogCollectorController),
		r,
	)
	traced := stage.TracedStage(sharedtypes.LogCollectorController, conditionType, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(sharedtypes.LogCollectorController).
		For(&incidentv1alpha1.Incident{}, builder.WithPredicates(stage.InputsChanged(logCollectionInputsDiffer))).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(incidentOfPod)).
		WatchesRawSource(breaker.WaitForLoad()).
		WatchesRawSource(incidentlock.Wakes(sharedtypes.LogCollectorController)).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile reconciles the cached Incident: the preconditions, a plan when stage.PlansAgain, apply, and one write.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.createRequest
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &incidentv1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the Incident: %w", err))
	}

	locked, refusal, err := incidentlock.TryLock(ctx, sharedtypes.LogCollectorController, incident)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to lock the Incident: %w", err)
	}

	if !locked {
		return refusal, nil
	}

	defer incidentlock.Unlock(incident)

	ctx = tracing.Step(ctx, tracing.StepPreconditions)

	if !checkPreconditions(ctx, incident) {
		return reconcile.Result{}, nil
	}

	plan := storedPlan(incident)
	planRule := storedRule(incident)

	if stage.PlansAgain(incident, conditionType, plan != nil) {
		ctx = tracing.Step(ctx, tracing.StepDecide)

		newPlan, ruleName, err := r.plan(ctx, &incident.Spec)
		if err != nil {
			planErr := fmt.Errorf("failed to plan the log collection: %w", err)

			return r.failReconcile(ctx, incident, "Cannot plan the log collection: "+err.Error(), planErr)
		}

		plan, planRule = newPlan, ruleName
	}

	stopped, err := breaker.Stops(ctx, planRule, incident.Spec.NodeMeta.Name)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the circuit breaker of the rule: %w", err)
	}

	if stopped {
		return reconcile.Result{}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition, requeueAfter, applyErr := r.apply(ctx, incident, plan)
	if applyErr != nil {
		applyErr = fmt.Errorf("failed to apply the log collection plan: %w", applyErr)
	}

	tracing.EndStep(ctx, applyErr)

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	var status *incidentv1alpha1.LogCollectionStatus

	statusStored := plan != nil || planRule != ""
	if statusStored {
		status = &incidentv1alpha1.LogCollectionStatus{Plan: plan, Rule: planRule}
	}

	reply, err := r.persist(ctx, incident, status, condition)
	if err != nil {
		return reconcile.Result{}, errors.Join(fmt.Errorf("failed to persist the log collection: %w", err), applyErr)
	}

	incidentlock.Record(reply)

	return reconcile.Result{RequeueAfter: requeueAfter}, applyErr
}

// failReconcile sets a plan error in LogCollected with the stored status at the generation of its plan, and returns it.
func (r *Reconciler) failReconcile(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	message string,
	reconcileErr error,
) (reconcile.Result, error) {
	tracing.EndStep(ctx, reconcileErr)

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	failed := stage.ErrorCondition(
		incident,
		incidentv1alpha1.StageCondition(incident, conditionType, incidentv1alpha1.ReasonInProgress, message),
	)

	reply, err := r.persist(ctx, incident, incident.Status.LogCollection.DeepCopy(), failed)
	if err != nil {
		return reconcile.Result{}, errors.Join(
			fmt.Errorf("failed to record the error of the reconcile: %w", err),
			reconcileErr,
		)
	}

	incidentlock.Record(reply)

	return reconcile.Result{}, reconcileErr
}

// storedPlan returns the plan in the log collection status of incident, or nil.
func storedPlan(incident *incidentv1alpha1.Incident) *incidentv1alpha1.LogCollectionPlan {
	if logCollection := incident.Status.LogCollection; logCollection != nil {
		return logCollection.Plan
	}

	return nil
}

// storedRule returns the rule in the log collection status of incident, or "".
func storedRule(incident *incidentv1alpha1.Incident) string {
	if logCollection := incident.Status.LogCollection; logCollection != nil {
		return logCollection.Rule
	}

	return ""
}

// persist writes status, or none for nil, and the condition at the generation of its plan, when one changed.
func (r *Reconciler) persist(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	status *incidentv1alpha1.LogCollectionStatus,
	condition metav1.Condition,
) (*unstructured.Unstructured, error) {
	unchanged := apiequality.Semantic.DeepEqual(status, incident.Status.LogCollection) &&
		!stage.ConditionChanged(incident, condition)
	if unchanged {
		return nil, nil
	}

	incidentStatus := &incidentv1alpha1.IncidentStatus{LogCollection: status}

	reply, err := stage.Record(ctx, r.client, incident, sharedtypes.LogCollectorController, incidentStatus, condition)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the log collection status: %w", err)
	}

	return reply, nil
}
