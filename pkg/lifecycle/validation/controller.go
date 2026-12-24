package validation

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "validation"

// decision is the decision of step 2: the ValidationRequest with its decided status, and the actions of step 4.
type decision struct {
	// request is the ValidationRequest with the decided status.
	request *incidentv1alpha1.ValidationRequest
	// err is the error of a test group whose test object step 2 could not read.
	err error
	// cleanup are the test objects of the finished attempts that the request controls: step 4 deletes them.
	cleanup []*unstructured.Unstructured
	// groupsToStart are the names of the test groups whose next attempt step 4 starts.
	groupsToStart []string
}

// Reconciler reconciles the ValidationRequests.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler
type Reconciler struct {
	client.Client
	// APIReader reads the API server directly: the test objects, and the reads where the cache can lag.
	APIReader client.Reader
	// Tests are the ValidationTests that the controller read when it started.
	Tests *Tests
	// Namespace is the namespace of the test objects.
	Namespace string
	// CheckPeriod is the time between two passes of a request with a running test group.
	CheckPeriod time.Duration
	// Readiness are the readiness criteria of the nodes of the NewNode requests.
	Readiness *readiness.Criteria

	// readinessFields are the fields of a Node that the readiness criteria read.
	readinessFields celrule.NodeFields
	// claimsMu locks claims.
	claimsMu sync.Mutex
	// claims holds, for each node, the request that the controller started last on the node, until it ends.
	claims map[string]claimant

	// cleanedMu locks cleaned.
	cleanedMu sync.Mutex
	// cleaned holds, by name, the UIDs of the ended requests with no test object left, until their delete.
	cleaned map[string]types.UID
}

// NewReconciler returns a Reconciler that runs tests in namespace, and checks a running test each checkPeriod.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: NewValidationRequestReconciler
func NewReconciler(
	kubeClient client.Client,
	apiReader client.Reader,
	tests *Tests,
	namespace string,
	checkPeriod time.Duration,
	criteria *readiness.Criteria,
) *Reconciler {
	if criteria == nil {
		criteria = &readiness.Criteria{}
	}

	expressions := make([]string, 0, len(criteria.Items))
	for _, criterion := range criteria.Items {
		expressions = append(expressions, criterion.Expression)
	}

	return &Reconciler{
		Client:          kubeClient,
		APIReader:       apiReader,
		Tests:           tests,
		Namespace:       namespace,
		CheckPeriod:     checkPeriod,
		Readiness:       criteria,
		readinessFields: celrule.ReadNodeFields(expressions, celrule.CriteriaOptions()...),
		claims:          map[string]claimant{},
		cleaned:         map[string]types.UID{},
	}
}

// SetupWithManager registers the controller with mgr, with the watches that the doc of the package names.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.SetupWithManager
func (r *Reconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager) error {
	readinessFieldsChanged := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(updateEvent event.UpdateEvent) bool {
			oldNode, oldOK := updateEvent.ObjectOld.(*corev1.Node)
			newNode, newOK := updateEvent.ObjectNew.(*corev1.Node)

			return oldOK && newOK && r.readinessFields.Changed(oldNode, newNode)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	nodeDeleted := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	nodesFreed := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(updateEvent event.UpdateEvent) bool {
			return !slices.Equal(heldNodes(updateEvent.ObjectOld), heldNodes(updateEvent.ObjectNew))
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	controllerBuilder := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&incidentv1alpha1.ValidationRequest{}).
		Watches(
			&incidentv1alpha1.ValidationRequest{},
			handler.EnqueueRequestsFromMapFunc(r.waitingRequests),
			builder.WithPredicates(nodesFreed),
		).
		Watches(
			&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.nodeToValidationRequest),
			builder.WithPredicates(nodeDeleted),
		).
		Watches(
			&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.nodeToNewNodeRequest),
			builder.WithPredicates(readinessFieldsChanged),
		)

	if r.Readiness.ResourceSlices.Enabled {
		controllerBuilder = controllerBuilder.Watches(
			&resourcev1.ResourceSlice{},
			handler.EnqueueRequestsFromMapFunc(r.resourceSliceToValidationRequest),
			builder.WithPredicates(healthcache.ResourceSliceDriverPredicate(r.Readiness.ResourceSlices.Drivers)),
		)
	}

	traced := stage.Traced[incidentv1alpha1.ValidationRequest](Name, mgr.GetCache(), r)
	if err := controllerBuilder.Complete(traced); err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// nodeToValidationRequest queues the unfinished requests that name the node.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.nodeToValidationRequest
func (r *Reconciler) nodeToValidationRequest(ctx context.Context, node client.Object) []reconcile.Request {
	return r.unfinishedRequests(ctx, node.GetName(), false)
}

// nodeToNewNodeRequest queues the unfinished NewNode requests that name the node: only they read the readiness.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.nodeToValidationRequest
func (r *Reconciler) nodeToNewNodeRequest(ctx context.Context, node client.Object) []reconcile.Request {
	return r.unfinishedRequests(ctx, node.GetName(), true)
}

// unfinishedRequests returns the unfinished requests that name the node, only the NewNode requests with newNodeOnly.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.nodeToValidationRequest
func (r *Reconciler) unfinishedRequests(ctx context.Context, nodeName string, newNodeOnly bool) []reconcile.Request {
	list := &incidentv1alpha1.ValidationRequestList{}
	nodeField := client.MatchingFields{healthcache.ValidationRequestNodeField: nodeName}

	if err := r.List(ctx, list, nodeField); err != nil {
		klog.FromContext(ctx).Error(err, "Failed to list the ValidationRequests of a node", "node", nodeName)

		return nil
	}

	var requests []reconcile.Request

	for _, vr := range list.Items {
		ended := vr.Status.Phase == incidentv1alpha1.ValidationPhaseSucceeded ||
			vr.Status.Phase == incidentv1alpha1.ValidationPhaseFailed
		otherTrigger := newNodeOnly && vr.Spec.Trigger != incidentv1alpha1.ValidationTriggerNewNode

		if ended || otherTrigger {
			continue
		}

		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: vr.Name}})
	}

	return requests
}

// resourceSliceToValidationRequest queues the unfinished requests that name the node of a ResourceSlice.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.resourceSliceToValidationRequest
func (r *Reconciler) resourceSliceToValidationRequest(
	ctx context.Context,
	resourceSlice client.Object,
) []reconcile.Request {
	nodeName := healthcache.ResourceSliceNodeName(resourceSlice)
	if len(nodeName) == 0 {
		return nil
	}

	return r.unfinishedRequests(ctx, nodeName, true)
}

// heldNodes returns the sorted nodes that the test groups of a Running request use, or none for another phase.
func heldNodes(object client.Object) []string {
	validationRequest, ok := object.(*incidentv1alpha1.ValidationRequest)
	if !ok || validationRequest.Status.Phase != incidentv1alpha1.ValidationPhaseRunning {
		return nil
	}

	var nodeNames []string

	for _, group := range validationRequest.Status.TestGroups {
		nodeNames = append(nodeNames, group.Nodes...)
	}

	slices.Sort(nodeNames)

	return slices.Compact(nodeNames)
}

// waitingRequests queues the pending requests that share a node with the changed request, which can free the node.
func (r *Reconciler) waitingRequests(ctx context.Context, object client.Object) []reconcile.Request {
	changed, ok := object.(*incidentv1alpha1.ValidationRequest)
	if !ok {
		return nil
	}

	var requests []reconcile.Request

	for _, nodeName := range changed.TargetNodeNames() {
		list := &incidentv1alpha1.ValidationRequestList{}
		nodeField := client.MatchingFields{healthcache.ValidationRequestNodeField: nodeName}

		if err := r.List(ctx, list, nodeField); err != nil {
			klog.FromContext(ctx).Error(err, "Failed to list the ValidationRequests of a node", "node", nodeName)

			continue
		}

		for _, vr := range list.Items {
			isChanged := vr.Name == changed.Name
			isPending := vr.Status.Phase == "" || vr.Status.Phase == incidentv1alpha1.ValidationPhasePending

			if isChanged || !isPending {
				continue
			}

			request := reconcile.Request{NamespacedName: types.NamespacedName{Name: vr.Name}}
			if !slices.Contains(requests, request) {
				requests = append(requests, request)
			}
		}
	}

	return requests
}

// Reconcile runs one pass on the ValidationRequest of req, in the five steps of package stage.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.Reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	validationRequest := &incidentv1alpha1.ValidationRequest{}

	err := r.Get(ctx, req.NamespacedName, validationRequest)
	if apierrors.IsNotFound(err) {
		r.forget(req.Name)

		return reconcile.Result{}, nil
	}

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to read the ValidationRequest: %w", err)
	}

	ctx = tracing.Step(ctx, tracing.StepPreconditions)

	if !r.checkPreconditions(validationRequest) {
		return reconcile.Result{RequeueAfter: r.nextRequeueAfter(validationRequest, false)}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepDecide)

	decision, err := r.decide(ctx, validationRequest)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to decide the status: %w", err)
	}

	if !apiequality.Semantic.DeepEqual(decision.request.Status, validationRequest.Status) {
		ctx = tracing.Step(ctx, tracing.StepPersistDecision)

		if err := r.persistDecision(ctx, validationRequest, decision); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to persist the decision: %w", err)
		}

		return reconcile.Result{}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	status, requeueAfter, err := r.execute(ctx, decision)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to execute the decision: %w", err)
	}

	if !apiequality.Semantic.DeepEqual(status, &validationRequest.Status) {
		ctx = tracing.Step(ctx, tracing.StepPersistCondition)

		if err := r.persistCondition(ctx, validationRequest, status); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to persist the status: %w", err)
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// persistDecision is step 3: it applies the decided status.
func (r *Reconciler) persistDecision(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	decision decision,
) error {
	return r.applyStatus(ctx, validationRequest, &decision.request.Status)
}

// persistCondition is step 5: it applies the status with the attempts that step 4 started.
func (r *Reconciler) persistCondition(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	status *incidentv1alpha1.ValidationRequestStatus,
) error {
	return r.applyStatus(ctx, validationRequest, status)
}

// applyStatus applies the fields of status that the controller owns, and ends the pass with no error on a conflict.
func (r *Reconciler) applyStatus(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	status *incidentv1alpha1.ValidationRequestStatus,
) error {
	owned := status.DeepCopy()
	for i := range owned.TestGroups {
		owned.TestGroups[i].Conditions = nil
		owned.TestGroups[i].Patch = nil
	}

	logger := klog.FromContext(ctx)

	_, err := kubeclient.ApplyStatus(ctx, r.Client, validationRequest, owned, Name, true)
	if apierrors.IsConflict(err) {
		logger.V(2).Info("ValidationRequest changed during the pass; the next pass reads it", "err", err)

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to apply the status of ValidationRequest %q: %w", validationRequest.Name, err)
	}

	countPhase(&validationRequest.Status, status)
	logger.V(2).Info("Recorded the status", "phase", status.Phase)

	return nil
}
