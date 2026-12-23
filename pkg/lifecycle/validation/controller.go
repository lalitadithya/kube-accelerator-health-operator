package validation

import (
	"context"
	"fmt"
	"slices"
	"sync"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "validation"

// decision is the decision of step 2: the ValidationRequest with its decided status, and the actions of step 4.
type decision struct {
	// request is the ValidationRequest with the decided status.
	request *v1alpha1.ValidationRequest
	// err is the error of a test group whose test resource step 2 could not read.
	err error
	// cleanup are the cached test resources of the finished attempts that the request controls: step 4 deletes them.
	cleanup []*unstructured.Unstructured
	// starts are the indexes in the status of the test groups whose next attempt step 4 starts.
	starts []int
}

// Reconciler reconciles the ValidationRequests.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler
type Reconciler struct {
	client.Client
	// APIReader reads the API server directly, for the reads where the cache can lag.
	APIReader client.Reader
	// TestObjects is the cache of the test resources in Namespace.
	TestObjects cache.Cache
	// Tests are the ValidationTests that the controller read when it started.
	Tests *Tests
	// Namespace is the namespace of the test resources.
	Namespace string
	// Readiness are the readiness criteria of the nodes of the NewNode requests.
	Readiness *readiness.Criteria

	// readinessFields are the fields of a Node that the readiness criteria read.
	readinessFields celrule.NodeFields
	// claimsMu locks claims.
	claimsMu sync.Mutex
	// claims holds, for each node, the UID of the request that the controller started last on the node.
	claims map[string]types.UID
}

// NewReconciler returns a Reconciler that runs tests in namespace with the readiness criteria, or none for nil.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: NewValidationRequestReconciler
func NewReconciler(cl client.Client, apiReader client.Reader, testObjects cache.Cache, tests *Tests,
	namespace string, criteria *readiness.Criteria) *Reconciler {
	if criteria == nil {
		criteria = &readiness.Criteria{}
	}

	expressions := make([]string, 0, len(criteria.Items))
	for _, criterion := range criteria.Items {
		expressions = append(expressions, criterion.Expression)
	}

	return &Reconciler{
		Client:          cl,
		APIReader:       apiReader,
		TestObjects:     testObjects,
		Tests:           tests,
		Namespace:       namespace,
		Readiness:       criteria,
		readinessFields: celrule.ReadNodeFields(expressions, celrule.CriteriaOptions()...),
		claims:          map[string]types.UID{},
	}
}

// SetupWithManager registers the controller with mgr, and watches the kinds of the test resources in Namespace.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.SetupWithManager
func (r *Reconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager) error {
	controllerManager := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.ValidationRequest{}).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestsFromMapFunc(r.waitingRequests)).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.nodeToValidationRequest),
			builder.WithPredicates(predicate.Funcs{
				CreateFunc: func(event.CreateEvent) bool { return false },
				UpdateFunc: func(e event.UpdateEvent) bool {
					oldNode, oldOK := e.ObjectOld.(*corev1.Node)
					newNode, newOK := e.ObjectNew.(*corev1.Node)

					return oldOK && newOK && r.readinessFields.Changed(oldNode, newNode)
				},
				GenericFunc: func(event.GenericEvent) bool { return false },
			}))

	if r.Readiness.ResourceSlices.Enabled {
		controllerManager = controllerManager.Watches(&resourcev1.ResourceSlice{},
			handler.EnqueueRequestsFromMapFunc(r.resourceSliceToValidationRequest),
			builder.WithPredicates(healthcache.ResourceSliceDriverPredicate(r.Readiness.ResourceSlices.Drivers)))
	}

	for _, gvk := range r.Tests.gvks() {
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(gvk)
		controllerManager = controllerManager.WatchesRawSource(source.Kind(r.TestObjects, u,
			handler.TypedEnqueueRequestForOwner[*unstructured.Unstructured](mgr.GetScheme(), mgr.GetRESTMapper(),
				&v1alpha1.ValidationRequest{}, handler.OnlyControllerOwner())))
	}

	if err := controllerManager.Complete(stage.Traced[v1alpha1.ValidationRequest](Name, mgr.GetCache(), r)); err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// nodeToValidationRequest queues the unfinished requests that name the node.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.nodeToValidationRequest
func (r *Reconciler) nodeToValidationRequest(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &v1alpha1.ValidationRequestList{}
	if err := r.List(ctx, list,
		client.MatchingFields{healthcache.ValidationRequestNodeField: obj.GetName()}); err != nil {
		klog.FromContext(ctx).Error(err, "Failed to list the ValidationRequests of a node", "node", obj.GetName())

		return nil
	}

	var requests []reconcile.Request

	for _, vr := range list.Items {
		if vr.Status.Phase == v1alpha1.ValidationPhaseSucceeded || vr.Status.Phase == v1alpha1.ValidationPhaseFailed {
			continue
		}

		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: vr.Name}})
	}

	return requests
}

// resourceSliceToValidationRequest queues the unfinished requests that name the node of a ResourceSlice.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.resourceSliceToValidationRequest
func (r *Reconciler) resourceSliceToValidationRequest(ctx context.Context, obj client.Object) []reconcile.Request {
	nodeName := healthcache.ResourceSliceNodeName(obj)
	if len(nodeName) == 0 {
		return nil
	}

	return r.nodeToValidationRequest(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}})
}

// waitingRequests queues the pending requests that share a node with the changed request, which can free the node.
func (r *Reconciler) waitingRequests(ctx context.Context, obj client.Object) []reconcile.Request {
	changed, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil
	}

	var requests []reconcile.Request

	for _, node := range changed.TargetNodeNames() {
		list := &v1alpha1.ValidationRequestList{}
		if err := r.List(ctx, list, client.MatchingFields{healthcache.ValidationRequestNodeField: node}); err != nil {
			klog.FromContext(ctx).Error(err, "Failed to list the ValidationRequests of a node", "node", node)

			continue
		}

		for _, vr := range list.Items {
			if vr.Name == changed.Name ||
				(vr.Status.Phase != "" && vr.Status.Phase != v1alpha1.ValidationPhasePending) {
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
	validationRequest := &v1alpha1.ValidationRequest{}
	if err := r.Get(ctx, req.NamespacedName, validationRequest); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the ValidationRequest: %w", err))
	}

	proceed, err := r.checkPreconditions(ctx, validationRequest)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the preconditions: %w", err)
	}

	if !proceed {
		return reconcile.Result{RequeueAfter: r.nextRequeueAfter(validationRequest, false)}, nil
	}

	decision, err := r.decide(ctx, validationRequest)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to decide the status: %w", err)
	}

	if !equality.Semantic.DeepEqual(decision.request.Status, validationRequest.Status) {
		if err := r.persistDecision(ctx, validationRequest, decision); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to persist the decision: %w", err)
		}

		return reconcile.Result{}, nil
	}

	status, requeueAfter, err := r.execute(ctx, decision)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to execute the decision: %w", err)
	}

	if !equality.Semantic.DeepEqual(status, &validationRequest.Status) {
		if err := r.persistCondition(ctx, validationRequest, status); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to persist the status: %w", err)
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// persistDecision is step 3: it applies the decided status.
func (r *Reconciler) persistDecision(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	d decision) error {
	return r.applyStatus(ctx, validationRequest, &d.request.Status)
}

// persistCondition is step 5: it applies the status with the attempts that step 4 started.
func (r *Reconciler) persistCondition(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	status *v1alpha1.ValidationRequestStatus) error {
	return r.applyStatus(ctx, validationRequest, status)
}

// applyStatus applies the fields of status that the controller owns, and ends the pass with no error on a conflict.
func (r *Reconciler) applyStatus(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	status *v1alpha1.ValidationRequestStatus) error {
	owned := status.DeepCopy()
	for i := range owned.TestGroups {
		owned.TestGroups[i].Conditions = nil
		owned.TestGroups[i].Patch = nil
	}

	logger := klog.FromContext(ctx)

	_, err := kubeclient.ApplyStatus(ctx, r.Client, validationRequest, owned, Name, true)
	if apierrors.IsConflict(err) {
		logger.V(2).Info("ValidationRequest changed during the pass; the next pass reads it", "error", err)

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to apply the status of ValidationRequest %q: %w", validationRequest.Name, err)
	}

	countPhase(&validationRequest.Status, status)
	logger.V(2).Info("Recorded the status", "phase", status.Phase)

	return nil
}
