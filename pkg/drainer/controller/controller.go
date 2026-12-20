package controller

import (
	"context"
	"errors"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "drainer"

// The condition of the stage, and the reasons of its states: the terminal states, the stop state and the work.
const (
	// conditionType is the condition of the stage.
	conditionType = v1alpha1.ConditionDrained
	// reasonSucceeded is the terminal state of success: no selected pod of the plan is on the node.
	reasonSucceeded = v1alpha1.ReasonSucceeded
	// reasonFailed is the terminal state of failure: the drain of the plan cannot run.
	reasonFailed = v1alpha1.ReasonFailed
	// reasonStopped is the stop state: no failure is True after an older plan.
	reasonStopped = v1alpha1.ReasonStopped
	// reasonRunning is the state while the drain moves pods.
	reasonRunning = v1alpha1.ReasonInProgress
)

// Reconciler reconciles the Incidents for the drain stage.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler
type Reconciler struct {
	// client reads the Incidents, the Nodes, the pods and the ResourceClaims from the cache, and writes the status.
	client client.Client
	// clientset evicts and deletes pods.
	clientset kubernetes.Interface
	// kinds are the device kinds of the pod device mapper, which a partial drain reads.
	kinds devices.Kinds
	// evaluator gives the drain section of a plan and the next steps of a drain.
	evaluator *evaluator.NodeDrainEvaluator
}

// NewReconciler returns a Reconciler with the client c of the manager, the clientset, the device kinds and evaluator.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: NewReconciler
func NewReconciler(c client.Client, clientset kubernetes.Interface, kinds devices.Kinds,
	evaluator *evaluator.NodeDrainEvaluator) *Reconciler {
	return &Reconciler{client: c, clientset: clientset, kinds: kinds, evaluator: evaluator}
}

// SetupWithManager registers the controller with mgr: it watches the Incidents and the pods.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.RunNodeStore
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&v1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.incidentOfPod)).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
}

// Reconcile runs a pass on the cached Incident: the preconditions, a plan for a changed generation, apply, one write.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.drainNode
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	if !checkPreconditions(ctx, incident) {
		return reconcile.Result{}, nil
	}

	entries := stage.IncidentEntryToReconcile(&incident.Spec)
	oldPlan, observedGeneration := storedPlan(incident)
	newPlan, generationChanged := oldPlan, observedGeneration != incident.Generation

	if generationChanged {
		plan, enabled, err := r.plan(ctx, incident.Name, entries)
		if err != nil || !enabled {
			return reconcile.Result{}, err
		}

		newPlan = plan
	}

	if newPlan == nil && oldPlan == nil {
		return reconcile.Result{}, nil
	}

	var (
		condition    metav1.Condition
		requeueAfter time.Duration
		err          error
	)

	if newPlan == nil {
		condition = drainedCondition(incident, reasonStopped, "Nothing to drain")
	} else {
		condition, requeueAfter, err = r.apply(ctx, incident, oldPlan, newPlan)
	}

	if writeErr := r.persist(ctx, incident, newPlan, condition, generationChanged); writeErr != nil {
		return reconcile.Result{}, errors.Join(writeErr, err)
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, err
}

// storedPlan returns the plan in the drain section of incident and the generation of the section, or nil and zero.
func storedPlan(incident *v1alpha1.Incident) (*v1alpha1.DrainPlan, int64) {
	if drain := incident.Status.Drain; drain != nil {
		return drain.Plan, drain.ObservedGeneration
	}

	return nil, 0
}

// drainedCondition returns the condition Drained with reason and message: True for success, else False.
func drainedCondition(incident *v1alpha1.Incident, reason, message string) metav1.Condition {
	status := metav1.ConditionFalse
	if reason == reasonSucceeded {
		status = metav1.ConditionTrue
	}

	return v1alpha1.StageCondition(incident, conditionType, status, reason, message)
}

// persist writes the plan, the condition and the generation of the Incident, when the generation or condition changed.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordDrain
func (r *Reconciler) persist(ctx context.Context, incident *v1alpha1.Incident, plan *v1alpha1.DrainPlan,
	condition metav1.Condition, generationChanged bool) error {
	if !generationChanged && !stage.ConditionChanged(incident, condition) {
		return nil
	}

	_, err := stage.Record(ctx, r.client, incident, Name,
		&v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{Plan: plan, ObservedGeneration: incident.Generation}},
		condition)

	return err
}
