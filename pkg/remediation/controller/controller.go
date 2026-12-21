package controller

import (
	"context"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/validationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "remediation"

// maxTests is the most ValidationTests that one ValidationRequest runs.
const maxTests = 16

// The condition of the stage, and the reasons of its states: the terminal states, the resolution and the work.
const (
	// conditionType is the condition of the stage.
	conditionType = v1alpha1.ConditionRemediated
	// reasonSucceeded is the terminal state of success: each entity passed its step and its validation.
	reasonSucceeded = v1alpha1.ReasonSucceeded
	// reasonFailed is the terminal state of failure: a step, a cool-down or a validation failed, or cannot run.
	reasonFailed = v1alpha1.ReasonFailed
	// reasonRunning is the state while a request, a cool-down or a validation runs.
	reasonRunning = v1alpha1.ReasonInProgress
)

// Reconciler reconciles the Incidents for the remediation stage, which also validates the remediated entities.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: FaultRemediationReconciler
type Reconciler struct {
	// client reads the Incidents, the Nodes and the requests from the cache, and writes the status of the stage.
	client client.Client
	// policies are the PipelinePolicies that the controller-manager read at its start.
	policies *pipelinepolicy.Policies
	// tests are the tests of the revalidation section of each rule that turns the validation on, by rule name.
	tests map[string][]string
	// remediationRequests creates the RemediationRequests and reads them from the cache.
	remediationRequests *remediationrequests.Client
	// validationRequests creates the ValidationRequests and reads them from the cache.
	validationRequests *validationrequests.Client
	// coolDown is the longest wait for a failure to resolve after the success of its RemediationRequest.
	coolDown time.Duration
	// priority is the order of the recovery actions in a merged ladder; the other actions follow by name.
	priority []string
	// clock gives the time of the cool-downs.
	clock clock.PassiveClock
}

// NewReconciler returns the Reconciler of the remediation stage, with the tests of each rule of policies.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: NewFaultRemediationReconciler
func NewReconciler(c client.Client, policies *pipelinepolicy.Policies,
	remediationRequests *remediationrequests.Client, validationRequests *validationrequests.Client,
	coolDown time.Duration, priority []string, clk clock.PassiveClock) *Reconciler {
	tests := map[string][]string{}

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Revalidation) {
		if !rule.Section.Enabled {
			continue
		}

		for _, test := range rule.Section.Tests {
			tests[rule.Name] = append(tests[rule.Name], test.Name)
		}
	}

	return &Reconciler{client: c, policies: policies, tests: tests, remediationRequests: remediationRequests,
		validationRequests: validationRequests, coolDown: coolDown, priority: priority, clock: clk}
}

// SetupWithManager registers the controller with mgr: it watches the Incidents and their requests.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.WatchNodeStore
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&v1alpha1.RemediationRequest{}, handler.EnqueueRequestsFromMapFunc(incidentOfRequest)).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestsFromMapFunc(incidentOfRequest)).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
}

// Reconcile runs a pass on the cached Incident: the preconditions, a plan for a changed generation, apply, one write.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.remediateNode
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	goOn, newWork := checkPreconditions(ctx, incident)
	if !goOn {
		return reconcile.Result{}, nil
	}

	oldPlan, observedGeneration := storedPlan(incident)
	generationChanged := observedGeneration != incident.Generation

	newPlan, enabled, err := r.planFor(ctx, &incident.Spec, oldPlan, generationChanged, newWork)
	if err != nil || !enabled {
		return reconcile.Result{}, err
	}

	if newPlan == nil && oldPlan == nil {
		return reconcile.Result{}, nil
	}

	condition, previous, requeueAfter, err := r.apply(ctx, incident, oldPlan, newPlan)
	if err != nil {
		return reconcile.Result{}, err
	}

	if previous {
		return reconcile.Result{RequeueAfter: requeueAfter},
			r.persist(ctx, incident, oldPlan, observedGeneration, condition, false)
	}

	return reconcile.Result{RequeueAfter: requeueAfter},
		r.persist(ctx, incident, newPlan, incident.Generation, condition, generationChanged)
}

// planFor returns the plan of apply: none with no new work, a new plan for a new generation, else the stored plan.
func (r *Reconciler) planFor(ctx context.Context, spec *v1alpha1.IncidentSpec, oldPlan *v1alpha1.RemediationPlan,
	generationChanged, newWork bool) (*v1alpha1.RemediationPlan, bool, error) {
	switch {
	case !newWork:
		return nil, true, nil
	case !generationChanged:
		return oldPlan, true, nil
	default:
		return r.plan(ctx, v1alpha1.NodeName(spec), spec)
	}
}

// storedPlan returns the plan in the remediation section of incident and the generation of the section, or nil and 0.
func storedPlan(incident *v1alpha1.Incident) (*v1alpha1.RemediationPlan, int64) {
	if remediation := incident.Status.Remediation; remediation != nil {
		return remediation.Plan, remediation.ObservedGeneration
	}

	return nil, 0
}

// remediatedCondition returns the condition Remediated with reason and message: True for success, else False.
func remediatedCondition(incident *v1alpha1.Incident, reason, message string) metav1.Condition {
	status := metav1.ConditionFalse
	if reason == reasonSucceeded {
		status = metav1.ConditionTrue
	}

	return v1alpha1.StageCondition(incident, conditionType, status, reason, message)
}

// persist writes plan, the condition and generation, when the generation or the condition changed.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordRemediation
func (r *Reconciler) persist(ctx context.Context, incident *v1alpha1.Incident, plan *v1alpha1.RemediationPlan,
	generation int64, condition metav1.Condition, generationChanged bool) error {
	condition.ObservedGeneration = generation
	if !generationChanged && !stage.ConditionChanged(incident, condition) {
		return nil
	}

	_, err := stage.Record(ctx, r.client, incident, Name, &v1alpha1.IncidentStatus{
		Remediation: &v1alpha1.RemediationStatus{Plan: plan, ObservedGeneration: generation}}, condition)

	return err
}
