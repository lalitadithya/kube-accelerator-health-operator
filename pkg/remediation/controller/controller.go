// Package controller implements the remediation stage. After the drain stage drained the node of an Incident, the stage
// creates a RemediationRequest that a remediation plugin performs. The remediation sections of the PipelinePolicies
// decide it. It records the remediation in the status of the Incident. It only remediates: the revalidation stage
// validates the node after the failures are resolved. It ports fault-remediation of NVSentinel in Kubernetes mode, for
// the first step of the recovery ladder.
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "remediation"

// Reconciler reconciles the Incidents for the remediation stage.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: FaultRemediationReconciler
type Reconciler struct {
	store    datastore.IncidentStore
	policies *pipelinepolicy.Policies
	// parameters are the parameters of the remediation section of each rule, by the name of the rule. The
	// RemediationRequest of a recorded decision gets them.
	parameters map[string]map[string]string
	requests   *requests.Client
	// nodes reads the Nodes from the API server. The controller keeps no Node cache, as fault-remediation does: it
	// reads a Node only when a pass needs one.
	nodes client.Reader
}

// NewReconciler returns the Reconciler of the remediation stage. It decides with the remediation sections of policies.
// nodes must read the Nodes from the API server.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: NewFaultRemediationReconciler
func NewReconciler(store datastore.IncidentStore, policies *pipelinepolicy.Policies, requests *requests.Client,
	nodes client.Reader) *Reconciler {
	parameters := map[string]map[string]string{}
	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Remediation) {
		parameters[rule.Name] = rule.Section.Parameters
	}

	return &Reconciler{store: store, policies: policies, parameters: parameters, requests: requests, nodes: nodes}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with every store. Each write of the status queues the next pass. A change of a
// RemediationRequest queues the Incident that controls it. So a request in progress needs no poll, unlike the
// maintenance CRs of fault-remediation.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.WatchNodeStore
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1alpha1.RemediationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Complete(r)
}

// Reconcile runs one pass on the Incident of req, in the five steps of package stage.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.remediateNode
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
	if !equality.Semantic.DeepEqual(decision, incident.Status.Remediation) {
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

// persistDecision is step 3. It records the decision with the current condition Remediated: an apply that leaves out
// the condition removes it.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.recordRemediation
func (r *Reconciler) persistDecision(ctx context.Context, incident *v1alpha1.Incident,
	decision *v1alpha1.RemediationStatus) error {
	var current metav1.Condition
	if condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRemediated); condition != nil {
		current = *condition
	}

	return r.store.RecordRemediation(ctx, incident, decision, current)
}

// persistCondition is step 5. It records the condition with the recorded remediation section.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.recordRemediation
func (r *Reconciler) persistCondition(ctx context.Context, incident *v1alpha1.Incident,
	condition metav1.Condition) error {
	return r.store.RecordRemediation(ctx, incident, incident.Status.Remediation, condition)
}
