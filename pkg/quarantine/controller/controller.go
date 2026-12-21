package controller

import (
	"context"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "quarantine"

// The condition of the stage, and the reasons of its states: the terminal states and the work.
const (
	// conditionType is the condition of the stage.
	conditionType = v1alpha1.ConditionQuarantined
	// reasonSucceeded is the state of a quarantined node: Quarantine, or Unquarantine that waits for the remediation.
	reasonSucceeded = v1alpha1.ReasonSucceeded
	// reasonUnquarantined is the terminal state of Unquarantine, and the stop state: the stage lifted the plan.
	reasonUnquarantined = v1alpha1.ReasonUnquarantined
	// reasonRunning is the state while a new quarantine waits for a circuit breaker.
	reasonRunning = v1alpha1.ReasonInProgress
)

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

// NewReconciler returns a Reconciler with the manager client c, the Node client, the policies, breakers and Node keys.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: NewReconciler
func NewReconciler(c client.Client, nodes typedcorev1.NodeInterface, policies *pipelinepolicy.Policies,
	breakers CircuitBreakers, nodeKeys nodecache.Keys) *Reconciler {
	return &Reconciler{client: c, nodes: nodes, policies: policies, breakers: breakers, nodeKeys: nodeKeys}
}

// SetupWithManager registers the controller with mgr: it watches the Incidents and their Nodes.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.setupNodeTriggers
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&v1.Node{}, handler.EnqueueRequestsFromMapFunc(r.incidentOfNode)).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
}

// Reconcile runs a pass on the cached Incident: the preconditions, a plan for a changed generation, apply, one write.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	if !checkPreconditions(ctx, incident) {
		return reconcile.Result{}, nil
	}

	oldPlan, observedGeneration := storedPlan(incident)
	newPlan, generationChanged := oldPlan, observedGeneration != incident.Generation

	if generationChanged {
		plan, enabled, err := r.plan(ctx, v1alpha1.NodeName(&incident.Spec), &incident.Spec)
		if err != nil || !enabled {
			return reconcile.Result{}, err
		}

		newPlan = plan
	}

	condition, previous, err := r.apply(ctx, incident, oldPlan, newPlan)
	if err != nil {
		return reconcile.Result{}, err
	}

	if previous {
		return reconcile.Result{}, r.persist(ctx, incident, oldPlan, observedGeneration, condition, false)
	}

	return reconcile.Result{}, r.persist(ctx, incident, newPlan, incident.Generation, condition, generationChanged)
}

// storedPlan returns the plan in the quarantine section of incident and the generation of the section, or nil and 0.
func storedPlan(incident *v1alpha1.Incident) (*v1alpha1.QuarantinePlan, int64) {
	if quarantine := incident.Status.Quarantine; quarantine != nil {
		return quarantine.Plan, quarantine.ObservedGeneration
	}

	return nil, 0
}

// quarantinedCondition returns the condition Quarantined with reason and message: True for success, else False.
func quarantinedCondition(incident *v1alpha1.Incident, reason, message string) metav1.Condition {
	status := metav1.ConditionFalse
	if reason == reasonSucceeded {
		status = metav1.ConditionTrue
	}

	return v1alpha1.StageCondition(incident, conditionType, status, reason, message)
}

// persist writes plan, the condition and generation, when the generation or the condition changed.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordQuarantine
func (r *Reconciler) persist(ctx context.Context, incident *v1alpha1.Incident, plan *v1alpha1.QuarantinePlan,
	generation int64, condition metav1.Condition, generationChanged bool) error {
	condition.ObservedGeneration = generation
	if !generationChanged && !stage.ConditionChanged(incident, condition) {
		return nil
	}

	_, err := stage.Record(ctx, r.client, incident, Name, &v1alpha1.IncidentStatus{
		Quarantine: &v1alpha1.QuarantineStatus{Plan: plan, ObservedGeneration: generation}}, condition)

	return err
}
