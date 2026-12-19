// Package controller is the controller of the quarantine stage. It applies the quarantine sections of the
// PipelinePolicies to the nodes of the open Incidents, so that the nodes get no new workloads. It records each
// quarantine in the status of its Incident. It ports fault-quarantine of NVSentinel in Kubernetes mode.
package controller

import (
	"context"
	"fmt"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "quarantine"

// Reconciler reconciles the Incidents for the quarantine stage.
type Reconciler struct {
	// client reads the Incidents from the cache of the manager, and writes the status and the finalizer of the stage.
	client client.Client
	// writes holds the replies of the last writes of the stage, for a cache that lags them.
	writes   *stage.LastWrites
	nodes    *nodeClient
	policies *pipelinepolicy.Policies
	breakers CircuitBreakers
}

// NewReconciler returns a Reconciler that reads the Incidents with c, the client of the manager, and writes them with
// c. It reads the Nodes from reader, the cache of the manager, and from the API server with nodes where the cache can
// lag. It patches the Nodes with nodes. It applies the quarantine sections of policies, and the circuit breakers stop
// it.
func NewReconciler(c client.Client, reader client.Reader, nodes typedcorev1.NodeInterface,
	policies *pipelinepolicy.Policies, breakers CircuitBreakers) *Reconciler {
	return &Reconciler{
		client: c,
		writes: stage.NewLastWrites(cachedIncident),
		nodes: &nodeClient{nodes: nodes, cache: reader, nodePatcher: kubeclient.NodePatcher{FieldManager: Name},
			keys: NodeKeys(policies)},
		policies: policies,
		breakers: breakers,
	}
}

// SetupWithManager registers the controller with mgr. Each change of an Incident queues the Incident. Thus each write
// of the status queues the next pass, and so does the condition Revalidated, which allows the release. A new Node can
// need a quarantine. A Node that lost a part of a quarantine needs a repair. A deleted Node lets a deleted Incident go.
// These Node events queue the Incident of the node. The controller reads the PipelinePolicies only when it starts.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.setupNodeTriggers
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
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
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		if apierrors.IsNotFound(err) {
			r.writes.Forget(req.Name)
		}

		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	incident = r.writes.Latest(incident)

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

	if err := r.applyFinalizer(ctx, incident, finalizer); err != nil {
		return fmt.Errorf("failed to %s Incident %s: %w", action, incident.Name, err)
	}

	klog.FromContext(ctx).V(2).Info(done, "node", incident.Name)

	return nil
}

// persistCondition is step 5. It records the decision and the condition Quarantined in one write: the quarantine
// section and the condition of the stage, and no other field.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordQuarantine
func (r *Reconciler) persistCondition(ctx context.Context, incident *v1alpha1.Incident,
	decision *v1alpha1.QuarantineStatus, condition metav1.Condition) error {
	reply, err := stage.Record(ctx, r.client, incident, Name, &v1alpha1.IncidentStatus{Quarantine: decision}, condition)
	if err != nil {
		return err
	}

	return r.writes.Remember(reply)
}
