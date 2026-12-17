// Package controller implements the revalidation stage. While the quarantine holds the node of an Incident, the stage
// keeps the decision of the revalidation sections of the PipelinePolicies for the open failures. When the failures
// are resolved after a full drain, and the remediation stage ended its remediation, it validates the node with a
// ValidationRequest. It records both in the status of the Incident. It ports the post-remediation validation of
// fault-quarantine of NVSentinel.
package controller

import (
	"context"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "revalidation"

// Reconciler reconciles the Incidents for the revalidation stage.
type Reconciler struct {
	store       datastore.IncidentStore
	policies    *pipelinepolicy.Policies
	validations *requests.Client
	// nodes reads the Nodes from the API server. The controller keeps no Node cache, as the remediation controller: it
	// reads a Node only when a pass evaluates the rules.
	nodes client.Reader
	// hasRules is true when a rule of the PipelinePolicies has a revalidation section. With no such rule, no failure
	// gets a test, and the stage needs no Node.
	hasRules bool
}

// NewReconciler returns the Reconciler of the revalidation stage. It decides with the revalidation sections of
// policies. nodes must read the Nodes from the API server.
func NewReconciler(store datastore.IncidentStore, policies *pipelinepolicy.Policies, validations *requests.Client,
	nodes client.Reader) *Reconciler {
	return &Reconciler{store: store, policies: policies, validations: validations, nodes: nodes,
		hasRules: len(pipelinepolicy.Rules(policies, pipelinepolicy.Revalidation)) > 0}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with every store. Each write of the status queues the next pass. A change of a
// ValidationRequest queues the Incident that controls it. So a request in progress needs no poll.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Complete(r)
}

// Reconcile runs one pass on the Incident of req, in the five steps of package stage.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident, err := r.store.Get(ctx, req.Name)
	if err != nil || incident == nil {
		return reconcile.Result{}, err
	}

	// Step 1: check the preconditions.
	proceed, err := r.checkPreconditions(ctx, incident)
	if err != nil || !proceed {
		return reconcile.Result{}, err
	}

	// Step 2: make the decision.
	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 3: persist the decision when it changed. The write ends the pass, and its event queues the next pass.
	if !equality.Semantic.DeepEqual(decision, incident.Status.Revalidation) {
		return reconcile.Result{}, r.persistDecision(ctx, incident, decision)
	}

	// Step 4: execute the decision.
	condition, requeueAfter, err := r.execute(ctx, incident, decision)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 5: persist the condition when it changed.
	if conditionChanged(incident, condition) {
		if err := r.persistCondition(ctx, incident, condition); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// conditionChanged reports whether condition differs from the current condition of its type: in its status, its
// reason or its message. A condition with no type changes nothing. A function of its own keeps Reconcile under the
// complexity limit of the linter.
func conditionChanged(incident *v1alpha1.Incident, condition metav1.Condition) bool {
	current := meta.FindStatusCondition(incident.Status.Conditions, condition.Type)

	return condition.Type != "" && (current == nil || current.Status != condition.Status ||
		current.Reason != condition.Reason || current.Message != condition.Message)
}

// decide is step 2. While a failure is open, it decides the tests of the node (see tests.go). After the resolution,
// it decides whether the node gets a validation (see revalidate.go). The decision is the revalidation section only:
// step 4 gives the condition Revalidated.
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (*v1alpha1.RevalidationStatus, error) {
	if !v1alpha1.IncidentResolved(&incident.Spec) {
		return r.decideTests(ctx, incident)
	}

	return decideRevalidation(incident), nil
}

// persistDecision is step 3. It records the decision with the current condition Revalidated: an apply that leaves out
// the condition removes it.
func (r *Reconciler) persistDecision(ctx context.Context, incident *v1alpha1.Incident,
	decision *v1alpha1.RevalidationStatus) error {
	var current metav1.Condition
	if condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRevalidated); condition != nil {
		current = *condition
	}

	return r.store.RecordRevalidation(ctx, incident, decision, current)
}

// persistCondition is step 5. It records the condition with the recorded revalidation section.
func (r *Reconciler) persistCondition(ctx context.Context, incident *v1alpha1.Incident,
	condition metav1.Condition) error {
	return r.store.RecordRevalidation(ctx, incident, incident.Status.Revalidation, condition)
}
