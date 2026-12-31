package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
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
		sharedtypes.QuarantineController,
		conditionType,
		incidentv1alpha1.ReasonSucceeded,
		incidentv1alpha1.ReasonUnquarantined,
		incidentv1alpha1.ReasonInProgress,
	)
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
	// nodeKeys are the Node keys that the cache of the manager keeps, for the labels of the plans.
	nodeKeys healthcache.Keys
}

// NewReconciler returns a Reconciler with the manager client, the Node client and the policies.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: NewReconciler
func NewReconciler(
	kubeClient client.Client,
	nodes typedcorev1.NodeInterface,
	policies *pipelinepolicy.Policies,
) *Reconciler {
	return &Reconciler{
		client:   kubeClient,
		nodes:    nodes,
		policies: policies,
		nodeKeys: healthcache.NodeKeys(policies),
	}
}

// SetupWithManager registers the controller with mgr, and watches Incidents, Nodes and lock wakes after the load.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.setupNodeTriggers
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	withEvents := events.Wrap(
		eventReason,
		&incidentv1alpha1.Incident{},
		mgr.GetCache(),
		mgr.GetEventRecorder(sharedtypes.QuarantineController),
		r,
	)
	traced := stage.TracedStage(sharedtypes.QuarantineController, conditionType, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(sharedtypes.QuarantineController).
		For(&incidentv1alpha1.Incident{}, builder.WithPredicates(stage.InputsChanged(quarantineInputsDiffer))).
		Watches(
			&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.incidentOfNode),
			builder.WithPredicates(healthcache.KeptFieldsChanged()),
		).
		WatchesRawSource(breaker.WaitForLoad()).
		WatchesRawSource(incidentlock.Wakes(sharedtypes.QuarantineController)).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile reconciles the cached Incident: the preconditions, a plan when stage.PlansAgain, apply, and one write.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &incidentv1alpha1.Incident{}

	err := r.client.Get(ctx, req.NamespacedName, incident)
	if err != nil {
		if apierrors.IsNotFound(err) {
			if err := breaker.Forget(ctx, req.Name); err != nil {
				return reconcile.Result{}, fmt.Errorf("failed to forget the quarantine of node %s: %w", req.Name, err)
			}

			return reconcile.Result{}, nil
		}

		return reconcile.Result{}, fmt.Errorf("failed to read the Incident: %w", err)
	}

	locked, refusal, err := incidentlock.TryLock(ctx, sharedtypes.QuarantineController, incident)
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

		plan, rule, enabled, err := r.plan(ctx, incident)
		if err != nil {
			planErr := fmt.Errorf("failed to plan the quarantine of node %s: %w", incident.Spec.NodeMeta.Name, err)

			return r.failReconcile(ctx, incident, "Cannot plan the quarantine: "+err.Error(), planErr)
		}

		if !enabled {
			return reconcile.Result{}, nil
		}

		newPlan, planRule = plan, rule
	}

	paused, err := breakerPauses(ctx, incident)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the circuit breaker of the rule: %w", err)
	}

	if paused {
		return reconcile.Result{}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition, previous, refused, err := r.apply(ctx, incident, newPlan, planRule)
	if err != nil {
		applyErr := fmt.Errorf("failed to apply the plan: %w", err)

		return r.failReconcile(ctx, incident, "Cannot apply the quarantine plan: "+err.Error(), applyErr)
	}

	if refused {
		return reconcile.Result{}, nil
	}

	recorded, generation := newPlan, incident.Generation
	if previous {
		recorded, generation = oldPlan, stage.PlanGeneration(incident, conditionType)
	}

	condition.ObservedGeneration = generation

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	reply, err := r.persist(ctx, incident, recorded, planRule, condition)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to record the plan: %w", err)
	}

	incidentlock.Record(reply)

	return reconcile.Result{}, nil
}

// failReconcile writes the error of a reconcile into Quarantined with the stored status, at the generation of its plan.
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

	reply, err := r.persist(ctx, incident, storedPlan(incident), storedRule(incident), failed)
	if err != nil {
		return reconcile.Result{}, errors.Join(
			fmt.Errorf("failed to record the error of the reconcile: %w", err),
			reconcileErr,
		)
	}

	incidentlock.Record(reply)

	return reconcile.Result{}, reconcileErr
}

// breakerPauses reports whether the circuit breaker of the rule of the quarantine that holds is TRIPPED, and logs it.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.breakerStops
func breakerPauses(ctx context.Context, incident *incidentv1alpha1.Incident) (bool, error) {
	quarantineHolds := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)
	if !quarantineHolds {
		return false, nil
	}

	return breaker.Stops(ctx, storedRule(incident), incident.Spec.NodeMeta.Name)
}

// storedPlan returns the plan in the quarantine status of incident, or nil.
func storedPlan(incident *incidentv1alpha1.Incident) *incidentv1alpha1.QuarantinePlan {
	if quarantine := incident.Status.Quarantine; quarantine != nil {
		return quarantine.Plan
	}

	return nil
}

// storedRule returns the rule in the quarantine status of incident, or "".
func storedRule(incident *incidentv1alpha1.Incident) string {
	if quarantine := incident.Status.Quarantine; quarantine != nil {
		return quarantine.Rule
	}

	return ""
}

// recordedRule returns the rule to record: the stored rule while the quarantine holds, else planRule.
func recordedRule(
	incident *incidentv1alpha1.Incident,
	planRule string,
	condition metav1.Condition,
) string {
	wasQuarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)

	quarantineHolds := wasQuarantined && condition.Status == metav1.ConditionTrue
	if quarantineHolds {
		return storedRule(incident)
	}

	return planRule
}

// persist writes plan and its rule, or no status with no plan, and the condition, when one changed.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordQuarantine
func (r *Reconciler) persist(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.QuarantinePlan,
	planRule string,
	condition metav1.Condition,
) (*unstructured.Unstructured, error) {
	rule := recordedRule(incident, planRule, condition)

	sameStatus := apiequality.Semantic.DeepEqual(plan, storedPlan(incident)) && rule == storedRule(incident)

	nothingChanged := sameStatus && !stage.ConditionChanged(incident, condition)
	if nothingChanged {
		return nil, nil
	}

	status := &incidentv1alpha1.IncidentStatus{}

	if plan != nil {
		status.Quarantine = &incidentv1alpha1.QuarantineStatus{
			Plan: plan,
			Rule: rule,
		}
	}

	reply, err := stage.Record(ctx, r.client, incident, sharedtypes.QuarantineController, status, condition)
	if err != nil {
		return nil, fmt.Errorf("failed to record the quarantine status: %w", err)
	}

	return reply, nil
}
