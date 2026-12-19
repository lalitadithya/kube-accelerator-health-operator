// Package controller implements the revalidation stage. The stage acts after the resolution of the failures of an
// Incident, when the remediation is done. The rule of the PipelinePolicies that decides on all the failures gives the
// tests. The stage validates the node with a ValidationRequest, and records the decision and its end in the status of
// the Incident. It reads the other stages only through the condition Remediated. It ports the post-remediation
// validation of fault-quarantine of NVSentinel, with no rule of a full drain.
package controller

import (
	"context"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "revalidation"

// Reconciler reconciles the Incidents for the revalidation stage.
type Reconciler struct {
	// client reads the Incidents from the cache of the manager, and writes the status of the stage.
	client client.Client
	// writes holds the replies of the last writes of the stage, for a cache that lags them.
	writes      *stage.LastWrites
	policies    *pipelinepolicy.Policies
	validations *requests.Client
	// nodes reads the Nodes from the API server. The controller keeps no Node cache, as the remediation controller: it
	// reads a Node only when a pass evaluates the rules.
	nodes client.Reader
	// hasRules is true when a rule of the PipelinePolicies has a revalidation section. With no such rule, the policy
	// stops each revalidation, and the stage needs no Node.
	hasRules bool
}

// NewReconciler returns the Reconciler of the revalidation stage. It reads the Incidents with c, the client of the
// manager, and writes them with c. It decides with the revalidation sections of policies. nodes must read the Nodes
// from the API server.
func NewReconciler(c client.Client, policies *pipelinepolicy.Policies, validations *requests.Client,
	nodes client.Reader) *Reconciler {
	return &Reconciler{client: c, writes: stage.NewLastWrites(cachedIncident), policies: policies,
		validations: validations, nodes: nodes,
		hasRules: len(pipelinepolicy.Rules(policies, pipelinepolicy.Revalidation)) > 0}
}

// SetupWithManager registers the controller with mgr. Each change of an Incident queues the Incident, so each write of
// the status queues the next pass. A change of a ValidationRequest queues the Incident that controls it. So a request
// in progress needs no poll.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
}

// Reconcile runs one pass on the Incident of req, in the five steps of package stage.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		if apierrors.IsNotFound(err) {
			r.writes.Forget(req.Name)
		}

		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	incident = r.writes.Latest(incident)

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
	if decisionChanged(incident, decision) {
		return reconcile.Result{}, r.persistDecision(ctx, incident, decision)
	}

	// Step 4: execute the decision as it is.
	condition, requeueAfter, err := r.execute(ctx, incident, decision)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 5: persist the condition when it changed, or when it has an older generation.
	if stage.ConditionChanged(incident, condition) {
		if err := r.persistCondition(ctx, incident, condition); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// decision is the decision of step 2: the revalidation section, the condition Revalidated of the pass, and the
// ValidationRequest that step 4 creates. Step 4 applies the decision as it is, and checks nothing again.
type decision struct {
	revalidation *v1alpha1.RevalidationStatus
	condition    metav1.Condition
	// create is true when step 4 creates the ValidationRequest of the section. The condition of the pass is then the
	// condition after the create.
	create bool
}

// decisionChanged reports whether step 3 records the decision: its revalidation section differs from the recorded one,
// or its condition changed. A function of its own keeps Reconcile under the complexity limit of the linter.
func decisionChanged(incident *v1alpha1.Incident, d decision) bool {
	return !equality.Semantic.DeepEqual(d.revalidation, incident.Status.Revalidation) ||
		stage.ConditionChanged(incident, d.condition)
}

// decide is step 2: it decides whether the node gets a validation (see revalidate.go).
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	return r.decideRevalidation(ctx, incident)
}

// persistDecision is step 3. It records the revalidation section of the decision with the condition of the decision.
// While a failure is open, the condition is the one of an earlier resolution, or none.
func (r *Reconciler) persistDecision(ctx context.Context, incident *v1alpha1.Incident, d decision) error {
	return r.record(ctx, incident, d.revalidation, d.condition)
}

// persistCondition is step 5. It records the condition with the recorded revalidation section.
func (r *Reconciler) persistCondition(ctx context.Context, incident *v1alpha1.Incident,
	condition metav1.Condition) error {
	return r.record(ctx, incident, incident.Status.Revalidation, condition)
}

// record applies the revalidation section and the condition Revalidated, and no other field.
func (r *Reconciler) record(ctx context.Context, incident *v1alpha1.Incident,
	revalidation *v1alpha1.RevalidationStatus, condition metav1.Condition) error {
	reply, err := stage.Record(ctx, r.client, incident, Name, &v1alpha1.IncidentStatus{Revalidation: revalidation},
		condition)
	if err != nil {
		return err
	}

	return r.writes.Remember(reply)
}
