package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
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
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentevent"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "drainer"

// eventReason is the reason of the `Warning` Event of a failed pass of the controller.
const eventReason = "DrainerPassFailed"

// The condition of the stage, and the reasons of its states: the terminal states, the stop state and the work.
const (
	// conditionType is the condition of the stage.
	conditionType = incidentv1alpha1.ConditionDrained
	// reasonSucceeded is the terminal state of success: no selected pod of the plan is on the node.
	reasonSucceeded = incidentv1alpha1.ReasonSucceeded
	// reasonFailed is the terminal state of failure: the drain of the plan cannot run.
	reasonFailed = incidentv1alpha1.ReasonFailed
	// reasonStopped is the stop state: no entry is open after an older plan.
	reasonStopped = incidentv1alpha1.ReasonStopped
	// reasonRunning is the state while the drain moves pods.
	reasonRunning = incidentv1alpha1.ReasonInProgress
)

// init adds 0 for each reason of the stage to the counter of the transitions of the stages.
func init() {
	stage.RegisterTransitions(Name, conditionType, reasonSucceeded, reasonFailed, reasonStopped, reasonRunning)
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
	// evaluator gives the drain section of a plan and the next steps of a drain.
	evaluator *evaluator.NodeDrainEvaluator
	// podLabelKeys are the pod label keys that the cache of the manager keeps, for the selectors of the plans.
	podLabelKeys []string
	// nodeKeys are the Node keys that the Node rules of the drain rules read, for the watch of the Node labels.
	nodeKeys nodecache.Keys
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
	withEvents := incidentevent.Wrap(eventReason, mgr.GetCache(), mgr.GetEventRecorder(Name), r)
	traced := stage.TracedStage(Name, conditionType, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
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
		WatchesRawSource(incidentlock.Wakes(Name)).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile runs a pass on the cached Incident: the preconditions, a plan for a changed generation, apply, one write.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.drainNode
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

	oldPlan, observedGeneration := storedPlan(incident)
	newPlan, planPolicy := oldPlan, storedPolicy(incident)

	if observedGeneration != incident.Generation {
		ctx = tracing.Step(ctx, tracing.StepDecide)

		plan, policy, enabled, planErr := r.plan(ctx, &incident.Spec)
		if planErr != nil {
			failed := drainedCondition(incident, reasonFailed, "Cannot plan the drain: "+planErr.Error())
			planErr = fmt.Errorf("failed to plan the drain: %w", planErr)

			tracing.EndStep(ctx, planErr)

			ctx = tracing.Step(ctx, tracing.StepPersistCondition)

			reply, err := r.persist(ctx, incident, oldPlan, planPolicy, storedStart(incident), observedGeneration, failed)
			if err != nil {
				return reconcile.Result{}, errors.Join(fmt.Errorf("failed to persist the drain: %w", err), planErr)
			}

			incidentlock.Record(reply)

			return reconcile.Result{}, planErr
		}

		if !enabled {
			return reconcile.Result{}, nil
		}

		newPlan, planPolicy = plan, policy
	}

	if newPlan == nil && oldPlan == nil {
		return reconcile.Result{}, nil
	}

	tripped, err := breaker.Tripped(planPolicy)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the circuit breakers: %w", err)
	}

	endedWhileTripped := tripped && stage.Reports(incident, conditionType, reasonSucceeded, reasonFailed, reasonStopped)
	if endedWhileTripped {
		klog.FromContext(ctx).V(2).Info("Paused the pass: the drain ended, and a circuit breaker of the policy is TRIPPED",
			"node", incidentv1alpha1.NodeName(&incident.Spec),
			"policy", planPolicy)

		return reconcile.Result{}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition := drainedCondition(incident, reasonRunning, breaker.WaitMessage)
	startedAt := drainStart(incident, newPlan)

	var (
		requeueAfter time.Duration
		applyErr     error
	)

	if !tripped {
		firstStep := newPlan != nil && startedAt == nil
		if firstStep {
			startedAt = ptr.To(metav1.Now().Rfc3339Copy())
		}

		condition, requeueAfter, applyErr = r.apply(ctx, incident, newPlan, startedAt)
	}

	if applyErr != nil {
		applyErr = fmt.Errorf("failed to apply the drain plan: %w", applyErr)
	}

	tracing.EndStep(ctx, applyErr)

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	reply, err := r.persist(ctx, incident, newPlan, planPolicy, startedAt, incident.Generation, condition)
	if err != nil {
		return reconcile.Result{}, errors.Join(fmt.Errorf("failed to persist the drain: %w", err), applyErr)
	}

	incidentlock.Record(reply)

	return reconcile.Result{RequeueAfter: requeueAfter}, applyErr
}

// storedPlan returns the plan in the drain section of incident and the generation of the section, or nil and zero.
func storedPlan(incident *incidentv1alpha1.Incident) (*incidentv1alpha1.DrainPlan, int64) {
	if drain := incident.Status.Drain; drain != nil {
		return drain.Plan, drain.ObservedGeneration
	}

	return nil, 0
}

// storedStart returns the start of the drain in the drain section of incident, or nil.
func storedStart(incident *incidentv1alpha1.Incident) *metav1.Time {
	if drain := incident.Status.Drain; drain != nil {
		return drain.StartedAt
	}

	return nil
}

// drainStart returns the stored start of the drain when the stored plan is plan: a new plan starts again, at nil.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: joinOrStart
func drainStart(incident *incidentv1alpha1.Incident, plan *incidentv1alpha1.DrainPlan) *metav1.Time {
	oldPlan, _ := storedPlan(incident)
	if !apiequality.Semantic.DeepEqual(oldPlan, plan) {
		return nil
	}

	return storedStart(incident)
}

// storedPolicy returns the policy in the drain section of incident, or "".
func storedPolicy(incident *incidentv1alpha1.Incident) string {
	if drain := incident.Status.Drain; drain != nil {
		return drain.Policy
	}

	return ""
}

// drainedCondition returns the condition Drained with reason and message: True for success, else False.
func drainedCondition(incident *incidentv1alpha1.Incident, reason, message string) metav1.Condition {
	status := metav1.ConditionFalse
	if reason == reasonSucceeded {
		status = metav1.ConditionTrue
	}

	return incidentv1alpha1.StageCondition(incident, conditionType, status, reason, message)
}

// persist writes plan, its policy and its start at generation, or no section at 0, and the condition, when one changed.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordDrain
func (r *Reconciler) persist(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.DrainPlan,
	policy string,
	startedAt *metav1.Time,
	generation int64,
	condition metav1.Condition,
) (*unstructured.Unstructured, error) {
	_, observedGeneration := storedPlan(incident)

	condition.ObservedGeneration = incident.Generation

	unchanged := observedGeneration == generation &&
		storedStart(incident).Equal(startedAt) &&
		!stage.ConditionChanged(incident, condition)
	if unchanged {
		return nil, nil
	}

	status := &incidentv1alpha1.IncidentStatus{}

	planStored := generation != 0
	if planStored {
		status.Drain = &incidentv1alpha1.DrainStatus{
			Plan:               plan,
			ObservedGeneration: generation,
			Policy:             policy,
			StartedAt:          startedAt,
		}
	}

	reply, err := stage.Record(ctx, r.client, incident, Name, status, condition)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the drain section: %w", err)
	}

	return reply, nil
}
