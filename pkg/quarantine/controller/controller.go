// Package controller is the controller of the quarantine stage. It applies the quarantine sections of the
// PipelinePolicies to the nodes of the open Incidents, so that the nodes get no new workloads. It records each
// quarantine in the status of its Incident. It ports fault-quarantine of NVSentinel in Kubernetes mode.
package controller

import (
	"context"
	"fmt"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "quarantine"

// Reconciler reconciles the Incidents for the quarantine stage.
type Reconciler struct {
	store    datastore.IncidentStore
	nodes    *nodeClient
	policies *pipelinepolicy.Policies
	breakers CircuitBreakers
}

// NewReconciler returns a Reconciler for the Incidents of store. It reads the Nodes from reader, the cache of the
// manager, and from the API server with nodes where the cache can lag. It patches the Nodes with nodes. It applies the
// quarantine sections of policies, and the circuit breakers stop it.
func NewReconciler(store datastore.IncidentStore, reader client.Reader, nodes typedcorev1.NodeInterface,
	policies *pipelinepolicy.Policies, breakers CircuitBreakers) *Reconciler {
	return &Reconciler{
		store:    store,
		nodes:    &nodeClient{nodes: nodes, cache: reader, nodePatcher: kubeclient.NodePatcher{FieldManager: Name}},
		policies: policies,
		breakers: breakers,
	}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with each store. Each write of the status queues the next pass, and so does the condition
// Revalidated, which allows the release. A new Node can need a quarantine. A Node that lost a part of a quarantine
// needs a repair. A deleted Node lets a deleted Incident go. These Node events queue the Incident of the node. The
// controller reads the PipelinePolicies only when it starts.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.setupNodeTriggers
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1.Node{}, handler.Funcs{
			CreateFunc: stage.QueueNewNode,
			UpdateFunc: queueChangedNode,
			DeleteFunc: queueDeletedNode,
		}).
		Complete(r)
}

// Reconcile runs one pass on the Incident of req, in the five steps of package stage.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident, err := r.store.Get(ctx, req.Name)
	if err != nil || incident == nil {
		return reconcile.Result{}, err
	}

	// Step 1: check the preconditions. A pass that stops can change the finalizer of the stage: the pass ends with the
	// write of the finalizer.
	proceed, finalizer, err := r.checkPreconditions(ctx, incident)
	if !proceed {
		if finalizer != controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer) {
			return reconcile.Result{}, r.persistFinalizer(ctx, incident, finalizer)
		}

		return reconcile.Result{}, err
	}

	// Step 2: make the decision.
	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 3: the quarantine skips it for a fast response. Step 4 applies the decision to the Node in the same pass,
	// and step 5 records the decision with its condition. Thus a failed node gets no new workloads one pass earlier.
	// The record of a quarantine comes after its Node update, so a record never names a quarantine that the Node does
	// not have.

	// Step 4: execute the decision.
	condition, requeueAfter, err := r.execute(ctx, incident, decision)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 5: persist the decision and the condition together, when either changed.
	if recordChanged(incident, decision, condition) {
		if err := r.persistCondition(ctx, incident, decision, condition); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// recordChanged reports whether step 5 records. The condition must have a type. Then step 5 records when the decision
// differs from the recorded quarantine, or when the status, the reason or the message of the condition changed. A
// condition with no type records nothing, so a decision that a circuit breaker stops stays out of the status. A
// function of its own keeps Reconcile under the complexity limit of the linter.
func recordChanged(incident *v1alpha1.Incident, decision *v1alpha1.QuarantineStatus, condition metav1.Condition) bool {
	current := meta.FindStatusCondition(incident.Status.Conditions, condition.Type)

	return condition.Type != "" && (!equality.Semantic.DeepEqual(decision, incident.Status.Quarantine) ||
		current == nil || current.Status != condition.Status || current.Reason != condition.Reason ||
		current.Message != condition.Message)
}

// persistFinalizer writes the finalizer of the stage that step 1 decided. It adds the finalizer before the first
// change of the Node, and removes it when no quarantine holds the node. The stage changes objects that it did not
// create, so it has a finalizer and this write.
func (r *Reconciler) persistFinalizer(ctx context.Context, incident *v1alpha1.Incident, finalizer bool) error {
	action, done := "add the finalizer to", "Added the finalizer before the quarantine of the node"
	if !finalizer {
		action, done = "remove the finalizer from", "Removed the finalizer: no quarantine holds the node"
	}

	if err := r.store.SetQuarantineFinalizer(ctx, incident, finalizer); err != nil {
		return fmt.Errorf("failed to %s Incident %s: %w", action, incident.Name, err)
	}

	klog.FromContext(ctx).V(2).Info(done, "node", incident.Name)

	return nil
}

// persistCondition is step 5. It records the decision and the condition Quarantined in one write.
func (r *Reconciler) persistCondition(ctx context.Context, incident *v1alpha1.Incident,
	decision *v1alpha1.QuarantineStatus, condition metav1.Condition) error {
	return r.store.RecordQuarantine(ctx, incident, decision, condition)
}
