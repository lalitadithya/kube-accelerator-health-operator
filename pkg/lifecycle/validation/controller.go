// Package validation implements the validation controller of the lifecycle stage. It ports the ValidationRequest
// controller of the lifecycle-manager of NVSentinel. The controller runs the tests of each ValidationRequest, and
// records the outcome of each test on each node. A node runs one request at a time, and a test runs on one node at a
// time. The template of a ValidationTest is a Job or a Pod, which this controller runs, or the custom resource of a
// Kubernetes-native test runner. The controller of the test runner runs that custom resource.
package validation

import (
	"context"
	"fmt"
	"slices"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "validation"

// decision is the decision of step 2: the ValidationRequest with its decided status, and the actions of step 4. err is
// the error of a test group whose test resource step 2 could not read. The decision then keeps the recorded status.
// Step 4 deletes the test resources of cleanup, and returns err. Step 4 applies the decision as it is, and checks
// nothing again.
type decision struct {
	request *v1alpha1.ValidationRequest
	err     error
	// cleanup are the test resources of the finished attempts that the cache still has: step 4 deletes them.
	cleanup []testObject
	// starts are the attempts that step 4 starts: one test resource for each.
	starts []attemptStart
}

// testObject is a test resource: the test of its kind, and its name.
type testObject struct {
	test *test
	name string
}

// attemptStart is an attempt that step 4 starts: the index of its test group in the status, and its test resource.
type attemptStart struct {
	group  int
	object testObject
}

// Reconciler reconciles the ValidationRequests.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler
type Reconciler struct {
	client.Client
	// APIReader reads the API server directly, for the reads where the cache can lag.
	APIReader client.Reader
	// TestObjects is the cache of the test resources in Namespace.
	TestObjects cache.Cache
	Scheme      *runtime.Scheme
	Tests       *Tests
	// Namespace is the namespace of the test resources.
	Namespace string

	// claims holds, for each node, the UID of the request that the controller started last on the node. It does the
	// work of the active-validation-request annotation of the lifecycle-manager. The cache can lag the status write
	// that starts a request. So the claim keeps a second request off the node until the cache shows that the first
	// request finished.
	claimsMu sync.Mutex
	claims   map[string]types.UID
}

// NewReconciler returns a Reconciler that reads and writes the requests with cl, and reads the API server with
// apiReader. It runs the tests in namespace, and testObjects is the cache of the test resources in namespace.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: NewValidationRequestReconciler
func NewReconciler(cl client.Client, apiReader client.Reader, testObjects cache.Cache, scheme *runtime.Scheme,
	tests *Tests, namespace string) *Reconciler {
	return &Reconciler{
		Client:      cl,
		APIReader:   apiReader,
		TestObjects: testObjects,
		Scheme:      scheme,
		Tests:       tests,
		Namespace:   namespace,
		claims:      map[string]types.UID{},
	}
}

// SetupWithManager registers the controller with mgr. Each write of the status queues the next pass: the watch of the
// requests has no predicate that drops a change of the status.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.SetupWithManager
func (r *Reconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager) error {
	if err := stage.IndexValidationRequestsByNode(ctx, mgr.GetFieldIndexer()); err != nil {
		return err
	}

	controllerManager := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.ValidationRequest{}).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestsFromMapFunc(r.waitingRequests)).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.nodeToValidationRequest),
			builder.WithPredicates(predicate.Funcs{
				CreateFunc:  func(event.CreateEvent) bool { return false },
				UpdateFunc:  func(event.UpdateEvent) bool { return false },
				GenericFunc: func(event.GenericEvent) bool { return false },
			}))

	// The templates of the ValidationTests give the kinds of the test resources at run time, so Owns cannot name
	// them. The controller watches each kind only in Namespace, through TestObjects.
	for _, gvk := range r.Tests.gvks() {
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(gvk)
		controllerManager = controllerManager.WatchesRawSource(source.Kind(r.TestObjects, u,
			handler.TypedEnqueueRequestForOwner[*unstructured.Unstructured](mgr.GetScheme(), mgr.GetRESTMapper(),
				&v1alpha1.ValidationRequest{}, handler.OnlyControllerOwner())))
	}

	return controllerManager.Complete(stage.Traced[v1alpha1.ValidationRequest](Name, mgr.GetCache(), r))
}

// nodeToValidationRequest queues the unfinished requests that target the deleted node by name. The lifecycle-manager
// reads the requests from the validation-session annotation of the node.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.nodeToValidationRequest
func (r *Reconciler) nodeToValidationRequest(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &v1alpha1.ValidationRequestList{}
	if err := r.List(ctx, list, client.MatchingFields{stage.ValidationRequestNodeField: obj.GetName()}); err != nil {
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

// waitingRequests queues the pending requests that share a node with the changed request. A request that ends, or
// that someone deletes, frees its nodes for them.
func (r *Reconciler) waitingRequests(ctx context.Context, obj client.Object) []reconcile.Request {
	changed, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil
	}

	var requests []reconcile.Request

	for _, node := range changed.TargetNodeNames() {
		list := &v1alpha1.ValidationRequestList{}
		if err := r.List(ctx, list, client.MatchingFields{stage.ValidationRequestNodeField: node}); err != nil {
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

// Reconcile runs one pass on the ValidationRequest of req, in the five steps of package stage. A change of the request,
// of its test resources, or of another request on its nodes queues a pass. The deletion of a Node that the request
// names also queues a pass. The only level-based trigger is the requeue at the timeout of a running attempt. The
// request has no timeout of its own.
//
// The phases:
//   - request: "" -> Pending -> Running -> Succeeded or Failed, or Pending -> Succeeded or Failed;
//   - test group: Pending -> Running -> Succeeded or Failed, and Running -> Pending for each retry.
//
// The request controls its test resources, so the garbage collector deletes them with the request. The request needs
// no finalizer.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.Reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	validationRequest, err := r.get(ctx, req.Name)
	if err != nil || validationRequest == nil {
		return reconcile.Result{}, err
	}

	// Step 1: check the preconditions.
	proceed, err := r.checkPreconditions(ctx, validationRequest)
	if err != nil || !proceed {
		return reconcile.Result{}, err
	}

	// Step 2: make the decision.
	decision, err := r.decide(ctx, validationRequest)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 3: persist the decision when it changed. The write ends the pass, and its event queues the next pass.
	if !equality.Semantic.DeepEqual(decision.request.Status, validationRequest.Status) {
		return reconcile.Result{}, r.persistDecision(ctx, validationRequest, decision)
	}

	// Step 4: execute the decision.
	status, requeueAfter, err := r.execute(ctx, validationRequest, decision)
	if err != nil {
		return reconcile.Result{}, err
	}

	// Step 5: persist the status when it changed. The status of a ValidationRequest has no condition of the controller:
	// step 5 records the attempts that step 4 started.
	if !equality.Semantic.DeepEqual(status, &validationRequest.Status) {
		if err := r.persistCondition(ctx, validationRequest, status); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// get reads the ValidationRequest named name from the cache. It returns nil for a request that is gone.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.Reconcile
func (r *Reconciler) get(ctx context.Context, name string) (*v1alpha1.ValidationRequest, error) {
	validationRequest := &v1alpha1.ValidationRequest{}

	err := r.Get(ctx, client.ObjectKey{Name: name}, validationRequest)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("get ValidationRequest %q: %w", name, err)
	}

	return validationRequest, nil
}

// persistDecision is step 3. It applies the decided status.
func (r *Reconciler) persistDecision(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	d decision) error {
	return r.applyStatus(ctx, validationRequest, &d.request.Status)
}

// persistCondition is step 5. It applies the status with the attempts that step 4 started.
func (r *Reconciler) persistCondition(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	status *v1alpha1.ValidationRequestStatus) error {
	return r.applyStatus(ctx, validationRequest, status)
}

// applyStatus applies status to validationRequest with a server-side apply of the field manager of the controller.
// The apply has the resourceVersion of the request that the pass read. A stale read gets a conflict, so the state
// machine never writes over a newer status. The plugin of the tests owns the conditions and the patch of each test
// group, so the apply leaves them out and keeps them.
//
// A conflict ends the pass with no error and no write. The event of the newer request queues the next pass, which
// adopts the test resources of this pass.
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
		return fmt.Errorf("apply the status of ValidationRequest %q: %w", validationRequest.Name, err)
	}

	countPhase(&validationRequest.Status, status)
	logger.V(2).Info("Recorded the status", "phase", status.Phase)

	return nil
}
