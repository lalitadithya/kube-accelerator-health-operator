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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "remediation"

// Reconciler reconciles the Incidents for the remediation stage.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: FaultRemediationReconciler
type Reconciler struct {
	// client reads the Incidents from the cache of the manager, and writes the status of the stage.
	client client.Client
	// writes holds the replies of the last writes of the stage, for a cache that lags them.
	writes *stage.LastWrites
	// policies holds the PipelinePolicies that the controller reads when it starts.
	policies *pipelinepolicy.Policies
	// parameters holds the parameters of the remediation section of each rule, by the name of the rule.
	parameters map[string]map[string]string
	// requests creates the RemediationRequests and reads their state.
	requests *requests.Client
	// nodes reads the Nodes from the API server.
	nodes client.Reader
}

// NewReconciler returns the Reconciler of the remediation stage, with the parameters of each rule of policies.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: NewFaultRemediationReconciler
func NewReconciler(c client.Client, policies *pipelinepolicy.Policies, requests *requests.Client,
	nodes client.Reader) *Reconciler {
	parameters := map[string]map[string]string{}
	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Remediation) {
		parameters[rule.Name] = rule.Section.Parameters
	}

	return &Reconciler{client: c, writes: stage.NewLastWrites(cache.RemediationIncident), policies: policies,
		parameters: parameters, requests: requests, nodes: nodes}
}

// SetupWithManager registers the controller with mgr, with a watch of the Incidents and of their RemediationRequests.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.WatchNodeStore
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Watches(&v1alpha1.RemediationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
}

// Reconcile runs one pass on the Incident of req, in the five steps of package stage.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.remediateNode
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

	if decisionChanged(incident, decision) || decision.failure != nil {
		return reconcile.Result{}, r.persistDecision(ctx, incident, decision)
	}

	condition, requeueAfter, err := r.execute(ctx, incident, decision)

	if stage.ConditionChanged(incident, condition) {
		if err := r.persistCondition(ctx, incident, condition); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, err
}

// decisionChanged reports whether the remediation section or the condition of d differs from the record.
func decisionChanged(incident *v1alpha1.Incident, d decision) bool {
	return !equality.Semantic.DeepEqual(d.remediation, incident.Status.Remediation) ||
		stage.ConditionChanged(incident, d.condition)
}

// persistDecision is step 3: it records d when it changed, and then returns the failure of d.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.recordRemediation
func (r *Reconciler) persistDecision(ctx context.Context, incident *v1alpha1.Incident, d decision) error {
	if decisionChanged(incident, d) {
		if err := r.record(ctx, incident, d.remediation, d.condition); err != nil {
			return err
		}
	}

	return d.failure
}

// persistCondition is step 5: it records the condition with the recorded remediation section.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.recordRemediation
func (r *Reconciler) persistCondition(ctx context.Context, incident *v1alpha1.Incident,
	condition metav1.Condition) error {
	return r.record(ctx, incident, incident.Status.Remediation, condition)
}

// record applies the remediation section and the condition Remediated, and no other field.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordRemediation
func (r *Reconciler) record(ctx context.Context, incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus,
	condition metav1.Condition) error {
	reply, err := stage.Record(ctx, r.client, incident, Name, &v1alpha1.IncidentStatus{Remediation: remediation},
		condition)
	if err != nil {
		return err
	}

	return r.writes.Remember(reply)
}
