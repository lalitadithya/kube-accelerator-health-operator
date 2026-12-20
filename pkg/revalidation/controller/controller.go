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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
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
	writes *stage.LastWrites
	// policies holds the PipelinePolicies that the controller reads when it starts.
	policies *pipelinepolicy.Policies
	// validations creates the ValidationRequests and reads their state.
	validations *requests.Client
	// nodes reads the Nodes from the API server.
	nodes client.Reader
	// hasRules is true when a rule of the PipelinePolicies has a revalidation section.
	hasRules bool
}

// NewReconciler returns the Reconciler of the revalidation stage, which decides with the rules of policies.
func NewReconciler(c client.Client, policies *pipelinepolicy.Policies, validations *requests.Client,
	nodes client.Reader) *Reconciler {
	return &Reconciler{client: c, writes: stage.NewLastWrites(cache.RevalidationIncident), policies: policies,
		validations: validations, nodes: nodes,
		hasRules: len(pipelinepolicy.Rules(policies, pipelinepolicy.Revalidation)) > 0}
}

// SetupWithManager registers the controller with mgr, with a watch of the Incidents and of their ValidationRequests.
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

	proceed, err := r.checkPreconditions(ctx, incident)
	if err != nil || !proceed {
		return reconcile.Result{}, err
	}

	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, err
	}

	if decisionChanged(incident, decision) {
		return reconcile.Result{}, r.persistDecision(ctx, incident, decision)
	}

	condition, requeueAfter, err := r.execute(ctx, incident, decision)
	if err != nil {
		return reconcile.Result{}, err
	}

	if stage.ConditionChanged(incident, condition) {
		if err := r.persistCondition(ctx, incident, condition); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// decision is the decision of step 2, which step 4 applies as it is.
type decision struct {
	// revalidation is the revalidation section of the decision.
	revalidation *v1alpha1.RevalidationStatus
	// condition is the condition Revalidated of the pass.
	condition metav1.Condition
	// create is true when step 4 creates the ValidationRequest of the section.
	create bool
}

// decisionChanged reports whether the revalidation section or the condition of d differs from the record.
func decisionChanged(incident *v1alpha1.Incident, d decision) bool {
	return !equality.Semantic.DeepEqual(d.revalidation, incident.Status.Revalidation) ||
		stage.ConditionChanged(incident, d.condition)
}

// decide is step 2: it decides whether the node gets a validation.
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	return r.decideRevalidation(ctx, incident)
}

// persistDecision is step 3: it records the revalidation section of d with the condition of d.
func (r *Reconciler) persistDecision(ctx context.Context, incident *v1alpha1.Incident, d decision) error {
	return r.record(ctx, incident, d.revalidation, d.condition)
}

// persistCondition is step 5: it records the condition with the recorded revalidation section.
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
