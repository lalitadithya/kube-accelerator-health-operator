package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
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
		sharedtypes.DrainerController,
		conditionType,
		incidentv1alpha1.ReasonSucceeded,
		incidentv1alpha1.ReasonFailed,
		incidentv1alpha1.ReasonInProgress,
	)
}

// Reconciler reconciles the Incidents for the drain stage.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler
type Reconciler struct {
	// client reads the Incidents, Nodes, pods, ResourceClaims and DrainRequests from the cache, and writes the status.
	client client.Client
	// clientset evicts and deletes pods.
	clientset kubernetes.Interface
	// kinds are the device kinds of the node-agent, which a partial drain reads.
	kinds incidentv1alpha1.DeviceKinds
	// evaluator gives the drain policy of a plan and the next steps of a drain.
	evaluator *evaluator.NodeDrainEvaluator
	// podLabelKeys are the pod label keys that the cache of the manager keeps, for the selectors of the plans.
	podLabelKeys []string
	// nodeKeys are the Node keys that the Node rules of the drain rules read, for the watch of the Node labels.
	nodeKeys healthcache.Keys
	// namespace is the namespace of the DrainRequests.
	namespace string
}

// NewReconciler returns a Reconciler with kubeClient, clientset, kinds, evaluator, policies and namespace.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: NewReconciler
func NewReconciler(
	kubeClient client.Client,
	clientset kubernetes.Interface,
	kinds incidentv1alpha1.DeviceKinds,
	evaluator *evaluator.NodeDrainEvaluator,
	policies *pipelinepolicy.Policies,
	namespace string,
) *Reconciler {
	return &Reconciler{
		client:       kubeClient,
		clientset:    clientset,
		kinds:        kinds,
		evaluator:    evaluator,
		podLabelKeys: healthcache.PodLabelKeys(policies),
		nodeKeys:     drainNodeKeys(policies),
		namespace:    namespace,
	}
}

// SetupWithManager registers the controller: it watches Incidents, pods, DrainRequests, Node labels and lock wakes.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.RunNodeStore
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	withEvents := events.Wrap(
		eventReason,
		&incidentv1alpha1.Incident{},
		mgr.GetCache(),
		mgr.GetEventRecorder(sharedtypes.DrainerController),
		r,
	)
	traced := stage.TracedStage(sharedtypes.DrainerController, conditionType, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(sharedtypes.DrainerController).
		For(&incidentv1alpha1.Incident{}, builder.WithPredicates(stage.InputsChanged(drainInputsDiffer))).
		Watches(
			&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.incidentOfPod),
			builder.WithPredicates(healthcache.NotInInitialList(), healthcache.KeptFieldsChanged()),
		).
		Watches(&incidentv1alpha1.DrainRequest{}, handler.EnqueueRequestsFromMapFunc(incidentOfDrainRequest)).
		Watches(
			&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.incidentsToPlan),
			builder.WithPredicates(drainLabelsChanged(r.nodeKeys)),
		).
		WatchesRawSource(breaker.WaitForLoad()).
		WatchesRawSource(incidentlock.Wakes(sharedtypes.DrainerController)).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile reconciles the cached Incident: the preconditions, a plan when stage.PlansAgain, apply, and one write.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.drainNode
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &incidentv1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the Incident: %w", err))
	}

	locked, refusal, err := incidentlock.TryLock(ctx, sharedtypes.DrainerController, incident)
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

	oldPlan := storedPlan(incident)
	newPlan, planRule := oldPlan, storedRule(incident)

	if stage.PlansAgain(incident, conditionType, oldPlan != nil) {
		ctx = tracing.Step(ctx, tracing.StepDecide)

		plan, ruleName, enabled, err := r.plan(ctx, &incident.Spec)
		if err != nil {
			planErr := fmt.Errorf("failed to plan the drain: %w", err)

			return r.failReconcile(ctx, incident, "Cannot plan the drain: "+err.Error(), planErr)
		}

		if !enabled {
			return reconcile.Result{}, nil
		}

		newPlan, planRule = plan, ruleName
	}

	stopped, err := breaker.Stops(ctx, planRule, incident.Spec.NodeMeta.Name)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the circuit breaker of the rule: %w", err)
	}

	if stopped {
		return reconcile.Result{}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	startedAt := drainStart(incident, newPlan)

	firstStep := startedAt == nil
	if firstStep {
		startedAt = ptr.To(metav1.Now().Rfc3339Copy())
	}

	condition, requeueAfter, applyErr := r.apply(ctx, incident, newPlan, startedAt)
	if applyErr != nil {
		applyErr = fmt.Errorf("failed to apply the drain plan: %w", applyErr)
	}

	tracing.EndStep(ctx, applyErr)

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	status := &incidentv1alpha1.DrainStatus{
		Plan:      newPlan,
		Rule:      planRule,
		StartedAt: startedAt,
	}

	reply, err := r.persist(ctx, incident, status, condition)
	if err != nil {
		return reconcile.Result{}, errors.Join(fmt.Errorf("failed to persist the drain: %w", err), applyErr)
	}

	incidentlock.Record(reply)

	return reconcile.Result{RequeueAfter: requeueAfter}, applyErr
}

// failReconcile writes a plan error into Drained with the stored status, at the generation of its plan, and returns it.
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
		incidentv1alpha1.StageCondition(incident, conditionType, incidentv1alpha1.ReasonFailed, message),
	)

	reply, err := r.persist(ctx, incident, incident.Status.Drain.DeepCopy(), failed)
	if err != nil {
		return reconcile.Result{}, errors.Join(fmt.Errorf("failed to persist the drain: %w", err), reconcileErr)
	}

	incidentlock.Record(reply)

	return reconcile.Result{}, reconcileErr
}

// storedPlan returns the plan in the drain status of incident, or nil.
func storedPlan(incident *incidentv1alpha1.Incident) *incidentv1alpha1.DrainPlan {
	if drain := incident.Status.Drain; drain != nil {
		return drain.Plan
	}

	return nil
}

// storedStart returns the start of the drain in the drain status of incident, or nil.
func storedStart(incident *incidentv1alpha1.Incident) *metav1.Time {
	if drain := incident.Status.Drain; drain != nil {
		return drain.StartedAt
	}

	return nil
}

// drainStart returns the stored start of the drain when the stored plan is plan: a new plan starts again, at nil.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: joinOrStart
func drainStart(incident *incidentv1alpha1.Incident, plan *incidentv1alpha1.DrainPlan) *metav1.Time {
	if !apiequality.Semantic.DeepEqual(storedPlan(incident), plan) {
		return nil
	}

	return storedStart(incident)
}

// storedRule returns the rule in the drain status of incident, or "".
func storedRule(incident *incidentv1alpha1.Incident) string {
	if drain := incident.Status.Drain; drain != nil {
		return drain.Rule
	}

	return ""
}

// persist writes status, or none for nil, and the condition at the generation of its plan, when one changed.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordDrain
func (r *Reconciler) persist(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	status *incidentv1alpha1.DrainStatus,
	condition metav1.Condition,
) (*unstructured.Unstructured, error) {
	unchanged := apiequality.Semantic.DeepEqual(status, incident.Status.Drain) &&
		!stage.ConditionChanged(incident, condition)
	if unchanged {
		return nil, nil
	}

	reply, err := stage.Record(
		ctx,
		r.client,
		incident,
		sharedtypes.DrainerController,
		&incidentv1alpha1.IncidentStatus{Drain: status},
		condition,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the drain status: %w", err)
	}

	return reply, nil
}
