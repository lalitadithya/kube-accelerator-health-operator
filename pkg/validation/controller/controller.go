package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/events"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// Reconciler reconciles the ValidationRequests.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler
type Reconciler struct {
	client.Client
	// Cache reads the test objects: the Jobs and the objects of the runner kinds of the tests.
	Cache client.Reader
	// APIReader reads the API server directly, where the cache can lag.
	APIReader client.Reader
	// Tests are the ValidationTests that the controller read when it started.
	Tests *validationtests.Tests
	// Namespace is the namespace of the test objects.
	Namespace string
	// Readiness are the readiness criteria of the nodes of the NewNode requests.
	Readiness *readiness.Criteria

	// readinessFields are the fields of a Node that the readiness criteria read.
	readinessFields celrule.NodeFields

	// mu locks cleaned.
	mu sync.Mutex
	// cleaned holds, by name, the UIDs of the ended requests with no test object left, until their delete.
	cleaned map[string]types.UID
	// written holds the resourceVersion of the last status write of each request.
	written stage.WrittenVersions

	// newObjects are the test objects that the reconciles created, until a read finds them in the cache.
	newObjects *newObjects
}

// NewReconciler returns a Reconciler that runs tests in namespace, and reads their test objects from cache.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: NewValidationRequestReconciler
func NewReconciler(
	kubeClient client.Client,
	cache client.Reader,
	apiReader client.Reader,
	tests *validationtests.Tests,
	namespace string,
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
		Cache:           cache,
		APIReader:       apiReader,
		Tests:           tests,
		Namespace:       namespace,
		Readiness:       criteria,
		readinessFields: celrule.ReadNodeFields(expressions, celrule.CriteriaOptions()...),
		cleaned:         map[string]types.UID{},
		newObjects:      &newObjects{created: map[string]time.Time{}},
	}
}

// testObjectReader returns the reader of the test objects, with the cache of the Reconciler.
func (r *Reconciler) testObjectReader() testObjects {
	return testObjects{
		cache:      r.Cache,
		newObjects: r.newObjects,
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

	testOutcomeEvents := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(updateEvent event.UpdateEvent) bool {
			return !apiequality.Semantic.DeepEqual(testConditions(updateEvent.ObjectOld), testConditions(updateEvent.ObjectNew))
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	controllerBuilder := ctrl.NewControllerManagedBy(mgr).
		Named(sharedtypes.ValidationController).
		For(&incidentv1alpha1.ValidationRequest{}).
		Owns(&batchv1.Job{}, builder.WithPredicates(testOutcomeEvents)).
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

	for _, runnerKind := range r.Tests.RunnerKinds() {
		runnerObject := &unstructured.Unstructured{}
		runnerObject.SetGroupVersionKind(runnerKind)
		controllerBuilder = controllerBuilder.Owns(runnerObject, builder.WithPredicates(testOutcomeEvents))
	}

	if r.Readiness.ResourceSlices.Enabled {
		controllerBuilder = controllerBuilder.Watches(
			&resourcev1.ResourceSlice{},
			handler.EnqueueRequestsFromMapFunc(r.resourceSliceToValidationRequest),
			builder.WithPredicates(healthcache.ResourceSliceDriverPredicate(r.Readiness.ResourceSlices.Drivers)),
		)
	}

	withEvents := events.Wrap(
		eventReason,
		&incidentv1alpha1.ValidationRequest{},
		mgr.GetCache(),
		mgr.GetEventRecorder(sharedtypes.ValidationController),
		r,
	)
	traced := stage.Traced[incidentv1alpha1.ValidationRequest](
		sharedtypes.ValidationController,
		mgr.GetCache(),
		withEvents,
	)

	if err := controllerBuilder.Complete(traced); err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// testConditions returns status.conditions of a test object: a Job as the cache keeps it, or the object of a runner.
func testConditions(testObject client.Object) any {
	switch object := testObject.(type) {
	case *batchv1.Job:
		return object.Status.Conditions
	case *unstructured.Unstructured:
		conditions, _, _ := unstructured.NestedFieldNoCopy(object.Object, "status", "conditions")

		return conditions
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

// Reconcile reconciles the ValidationRequest of req, in the four steps of package stage, with one status write.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.Reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	validationRequest := &incidentv1alpha1.ValidationRequest{}

	err := r.Get(ctx, req.NamespacedName, validationRequest)
	if err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(req.Name)

			return reconcile.Result{}, nil
		}

		return reconcile.Result{}, fmt.Errorf("failed to read the ValidationRequest: %w", err)
	}

	ctx = tracing.Step(ctx, tracing.StepPreconditions)

	cacheBehind, err := r.written.CacheBehind(ctx, validationRequest.Name, validationRequest.ResourceVersion)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the cache: %w", err)
	}

	if cacheBehind {
		return reconcile.Result{}, nil
	}

	if !r.checkPreconditions(validationRequest) {
		return reconcile.Result{RequeueAfter: r.nextRequeueAfter(validationRequest)}, nil
	}

	ctx = tracing.Step(ctx, tracing.StepDecide)

	decision, err := r.decide(ctx, validationRequest)
	if err != nil {
		decideErr := fmt.Errorf("failed to decide the status: %w", err)

		tracing.EndStep(ctx, decideErr)

		ctx = tracing.Step(ctx, tracing.StepPersistCondition)

		status := withValidated(validationRequest, validationRequest.Status.DeepCopy(), decideErr)
		if err := r.persist(ctx, validationRequest, status); err != nil {
			return reconcile.Result{}, errors.Join(fmt.Errorf("failed to persist the status: %w", err), decideErr)
		}

		return reconcile.Result{}, decideErr
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	status, requeueAfter, executeErr := r.execute(ctx, decision)
	if executeErr != nil {
		executeErr = fmt.Errorf("failed to execute the decision: %w", executeErr)
	}

	tracing.EndStep(ctx, executeErr)

	ctx = tracing.Step(ctx, tracing.StepPersistCondition)

	if err := r.persist(ctx, validationRequest, withValidated(validationRequest, status, executeErr)); err != nil {
		return reconcile.Result{}, errors.Join(fmt.Errorf("failed to persist the status: %w", err), executeErr)
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, executeErr
}

// withValidated sets Validated in status from its phase, with the reconcile error in its message, and returns status.
func withValidated(
	validationRequest *incidentv1alpha1.ValidationRequest,
	status *incidentv1alpha1.ValidationRequestStatus,
	reconcileErr error,
) *incidentv1alpha1.ValidationRequestStatus {
	validated := metav1.Condition{
		Type:               incidentv1alpha1.ConditionValidated,
		Status:             metav1.ConditionFalse,
		Reason:             incidentv1alpha1.ReasonInProgress,
		ObservedGeneration: validationRequest.Generation,
	}

	switch status.Phase {
	case incidentv1alpha1.ValidationPhaseSucceeded:
		validated.Status, validated.Reason, validated.Message = metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded,
			"The request succeeded"
	case incidentv1alpha1.ValidationPhaseFailed:
		validated.Reason, validated.Message = incidentv1alpha1.ReasonFailed, "The request failed"
	case incidentv1alpha1.ValidationPhaseRunning:
		validated.Message = "The tests run"
	case "", incidentv1alpha1.ValidationPhasePending:
		validated.Message = "The tests wait to start"
	}

	if reconcileErr != nil {
		validated.Message += ": " + reconcileErr.Error()
	}

	meta.SetStatusCondition(&status.Conditions, validated)

	return status
}

// persist is step 4: it applies the owned fields of a changed status, and records the resourceVersion of the write.
func (r *Reconciler) persist(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	status *incidentv1alpha1.ValidationRequestStatus,
) error {
	unchanged := status == nil || apiequality.Semantic.DeepEqual(status, &validationRequest.Status)
	if unchanged {
		return nil
	}

	owned := status.DeepCopy()
	for i := range owned.TestGroups {
		owned.TestGroups[i].Conditions = nil
		owned.TestGroups[i].Patch = nil
	}

	owned.Conditions = slices.DeleteFunc(owned.Conditions, func(condition metav1.Condition) bool {
		return condition.Type != incidentv1alpha1.ConditionValidated
	})

	logger := klog.FromContext(ctx)

	reply, err := kubeclient.ApplyStatus(ctx, r.Client, validationRequest, owned, sharedtypes.ValidationController, true)
	if err != nil {
		if apierrors.IsConflict(err) {
			logger.V(2).Info("ValidationRequest changed during the reconcile; the next reconcile reads it", "err", err)

			return nil
		}

		return fmt.Errorf("failed to apply the status of ValidationRequest %q: %w", validationRequest.Name, err)
	}

	r.written.Store(validationRequest.Name, reply.GetResourceVersion())

	for _, condition := range owned.Conditions {
		stage.AddChange(ctx, validationRequest, validationRequest.Status.Conditions, condition)
	}

	countPhase(&validationRequest.Status, status)
	logger.V(2).Info("Recorded the status", "phase", status.Phase)

	return nil
}
