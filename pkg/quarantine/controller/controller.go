package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentevent"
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
	// nodeKeys are the Node keys that the cache of the manager keeps, for the labels of the plans.
	nodeKeys nodecache.Keys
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
	withEvents := incidentevent.Wrap(eventReason, mgr.GetCache(), mgr.GetEventRecorder(Name), r)
	traced := stage.TracedStage(Name, conditionType, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&incidentv1alpha1.Incident{}, builder.WithPredicates(stage.InputsChanged(quarantineInputsDiffer))).
		Watches(
			&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.incidentOfNode),
			builder.WithPredicates(healthcache.KeptFieldsChanged()),
		).
		WatchesRawSource(breaker.WaitForLoad()).
		WatchesRawSource(incidentlock.Wakes(Name)).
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

	err := r.client.Get(ctx, req.NamespacedName, incident)
	if apierrors.IsNotFound(err) {
		if err := breaker.Forget(ctx, req.Name); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to forget the quarantine of node %s: %w", req.Name, err)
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

	ctx = tracing.Step(ctx, tracing.StepPreconditions)

	if !checkPreconditions(ctx, incident) {
		return reconcile.Result{}, nil
	}

	oldPlan, observedGeneration := storedPlan(incident)
	newPlan, planRule := oldPlan, storedRule(incident)

	if observedGeneration != incident.Generation {
		ctx = tracing.Step(ctx, tracing.StepDecide)

		plan, rule, enabled, err := r.plan(ctx, incident)
		if err != nil {
			planErr := fmt.Errorf("failed to plan the quarantine of node %s: %w", incidentv1alpha1.NodeName(&incident.Spec), err)

			return r.failPass(ctx, incident, "Cannot plan the quarantine: "+err.Error(), planErr)
		}

		if !enabled {
			return reconcile.Result{}, nil
		}

		newPlan, planRule = plan, rule
	}

	paused, err := breakerPauses(ctx, incident)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the circuit breakers: %w", err)
	}

	if paused {
		return reconcile.Result{}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition, previous, err := r.apply(ctx, incident, newPlan, planRule.name)
	if err != nil {
		applyErr := fmt.Errorf("failed to apply the plan: %w", err)

		return r.failPass(ctx, incident, "Cannot apply the quarantine plan: "+err.Error(), applyErr)
	}

	recorded, generation := newPlan, incident.Generation
	if previous {
		recorded, generation = oldPlan, observedGeneration
	}

	condition.ObservedGeneration = generation

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	reply, err := r.persist(ctx, incident, recorded, planRule, generation, condition)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to record the plan: %w", err)
	}

	incidentlock.Record(reply)

	return reconcile.Result{}, nil
}

// failPass writes the error of a pass into Quarantined with the stored section; a held quarantine keeps its generation.
func (r *Reconciler) failPass(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	message string,
	passErr error,
) (reconcile.Result, error) {
	tracing.EndStep(ctx, passErr)

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	failed := stage.ErrorCondition(incident, quarantinedCondition(incident, reasonRunning, message))

	held := meta.FindStatusCondition(incident.Status.Conditions, conditionType)

	quarantineHolds := held != nil && held.Status == metav1.ConditionTrue
	if quarantineHolds {
		failed = quarantinedCondition(incident, reasonSucceeded, message)
		failed.ObservedGeneration = held.ObservedGeneration
	}

	oldPlan, observedGeneration := storedPlan(incident)

	reply, err := r.persist(ctx, incident, oldPlan, storedRule(incident), observedGeneration, failed)
	if err != nil {
		return reconcile.Result{}, errors.Join(fmt.Errorf("failed to record the error of the pass: %w", err), passErr)
	}

	incidentlock.Record(reply)

	return reconcile.Result{}, passErr
}

// breakerPauses reports whether a circuit breaker of the policy of the quarantine that holds is TRIPPED, and logs it.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.breakerStops
func breakerPauses(ctx context.Context, incident *incidentv1alpha1.Incident) (bool, error) {
	quarantineHolds := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)
	if !quarantineHolds {
		return false, nil
	}

	policy := storedRule(incident).policy

	tripped, err := breaker.Tripped(policy)
	if err != nil {
		return true, fmt.Errorf("failed to read the state of PipelinePolicy %s: %w", policy, err)
	}

	if tripped {
		klog.FromContext(ctx).V(2).Info("Paused the pass: a circuit breaker of the policy of the quarantine is TRIPPED",
			"node", incidentv1alpha1.NodeName(&incident.Spec),
			"policy", policy)
	}

	return tripped, nil
}

// storedPlan returns the plan in the quarantine section of incident and the generation of the section, or nil and 0.
func storedPlan(incident *incidentv1alpha1.Incident) (*incidentv1alpha1.QuarantinePlan, int64) {
	if quarantine := incident.Status.Quarantine; quarantine != nil {
		return quarantine.Plan, quarantine.ObservedGeneration
	}

	return nil, 0
}

// quarantineRule is the rule that decides a Quarantine plan: its policy, and its name as policy/rule.
type quarantineRule struct {
	// policy is the name of the PipelinePolicy of the rule.
	policy string
	// name is the name of the rule as policy/rule.
	name string
}

// storedRule returns the rule in the quarantine section of incident, or no rule.
func storedRule(incident *incidentv1alpha1.Incident) quarantineRule {
	if quarantine := incident.Status.Quarantine; quarantine != nil {
		return quarantineRule{policy: quarantine.Policy, name: quarantine.Rule}
	}

	return quarantineRule{}
}

// recordedRule returns the rule to record: the stored rule while the quarantine holds, else planRule.
func recordedRule(
	incident *incidentv1alpha1.Incident,
	planRule quarantineRule,
	condition metav1.Condition,
) quarantineRule {
	wasQuarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)

	quarantineHolds := wasQuarantined && condition.Status == metav1.ConditionTrue
	if quarantineHolds {
		return storedRule(incident)
	}

	return planRule
}

// quarantinedCondition returns the condition Quarantined with reason and message: True for success, else False.
func quarantinedCondition(incident *incidentv1alpha1.Incident, reason, message string) metav1.Condition {
	status := metav1.ConditionFalse
	if reason == reasonSucceeded {
		status = metav1.ConditionTrue
	}

	return incidentv1alpha1.StageCondition(incident, conditionType, status, reason, message)
}

// persist writes plan and its rule at generation, or no section at 0, and the condition, when one changed.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordQuarantine
func (r *Reconciler) persist(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.QuarantinePlan,
	planRule quarantineRule,
	generation int64,
	condition metav1.Condition,
) (*unstructured.Unstructured, error) {
	_, observedGeneration := storedPlan(incident)
	rule := recordedRule(incident, planRule, condition)

	sameSection := generation == observedGeneration && rule == storedRule(incident)

	nothingChanged := sameSection && !stage.ConditionChanged(incident, condition)
	if nothingChanged {
		return nil, nil
	}

	status := &incidentv1alpha1.IncidentStatus{}

	planStored := generation != 0
	if planStored {
		status.Quarantine = &incidentv1alpha1.QuarantineStatus{
			Plan:               plan,
			ObservedGeneration: generation,
			Policy:             rule.policy,
			Rule:               rule.name,
		}
	}

	reply, err := stage.Record(ctx, r.client, incident, Name, status, condition)
	if err != nil {
		return nil, fmt.Errorf("failed to record the quarantine section: %w", err)
	}

	return reply, nil
}
