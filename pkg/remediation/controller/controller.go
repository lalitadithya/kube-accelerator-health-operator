// Package controller implements the controller of the remediation stage. It remediates the nodes of the Incidents that
// the drain stage drained, as the RemediationPolicies say: it creates a RemediationRequest that a remediation plugin
// performs, and records the remediation in the status of the Incident. While the failures of the node are open, it
// keeps the tests of each rule that matches one of them. When the failures are resolved after a full drain, it
// revalidates the node: it creates a ValidationRequest with the tests, and records the outcome. It is the
// fault-remediation of NVSentinel, in its Kubernetes mode, for the first step of the recovery ladder of a node, with
// the post-remediation validation of the fault-quarantine of NVSentinel.
package controller

import (
	"context"

	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/revalidation"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "remediation"

// Reconciler reconciles the Incidents for the remediation stage.
type Reconciler struct {
	store       datastore.IncidentStore
	policies    *evaluator.Policies
	requests    *requests.Client
	validations *revalidation.Client
	// nodes reads the Nodes from the API server. The controller keeps no Node cache, as fault-remediation does: it
	// reads a Node only when a pass has work.
	nodes client.Reader
}

// NewReconciler returns a Reconciler that reads the Incidents from store, decides the remediations with policies,
// creates the RemediationRequests with requests and the ValidationRequests of the revalidations with validations, and
// reads the Nodes with nodes.
func NewReconciler(store datastore.IncidentStore, policies *evaluator.Policies, requests *requests.Client,
	validations *revalidation.Client, nodes client.Reader) *Reconciler {
	return &Reconciler{store: store, policies: policies, requests: requests, validations: validations, nodes: nodes}
}

// SetupWithManager registers the controller with mgr. The Incidents come from the source of the store, so the
// controller works the same with every store. A change of a RemediationRequest, such as a condition that its plugin
// sets, queues the Incident that controls it. So a running remediation needs no poll, where fault-remediation polls
// the maintenance CRs, whose kinds it does not know before it reads its configuration. A change of a ValidationRequest,
// such as its end, queues the Incident that controls it in the same way.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WatchesRawSource(r.store.Source()).
		Watches(&v1alpha1.RemediationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(),
			&v1alpha1.Incident{}, handler.OnlyControllerOwner())).
		Complete(r)
}

// Reconcile remediates the node of one Incident.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	incident, err := r.store.Get(ctx, req.Name)
	if err != nil {
		return reconcile.Result{}, err
	}

	// The logger of the request already names the Incident.
	if incident == nil {
		logger.V(4).Info("No Incident")

		return reconcile.Result{}, nil
	}

	logger.V(4).Info("Reconciling Incident", "generation", incident.Generation)

	return r.remediateNode(ctx, incident)
}
