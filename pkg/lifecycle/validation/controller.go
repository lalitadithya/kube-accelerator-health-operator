// Package validation implements the validation controller of the lifecycle stage. It runs the tests of the
// ValidationRequests on their nodes, and records the outcome of each test on each node, as the ValidationRequest
// controller of the lifecycle-manager of NVSentinel does. It runs one ValidationRequest at a time on a node, and each
// test on one node at a time, from the template of its ValidationTest: a Job or a Pod, which it runs itself, or the
// custom resource of a Kubernetes-native test runner, whose controller runs the test.
package validation

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "validation"

// targetNodeField indexes the ValidationRequests by the names of the nodes that they target.
const targetNodeField = ".spec.targets.name"

// Reconciler reconciles the ValidationRequests.
type Reconciler struct {
	client.Client
	// APIReader reads the API server, where the cache can lag.
	APIReader client.Reader
	// TestObjects is the cache of the resources of the attempts, in Namespace.
	TestObjects cache.Cache
	Scheme      *runtime.Scheme
	Tests       *Tests
	// Namespace is the namespace of the resources of the attempts.
	Namespace string

	// claims holds, for each node, the UID of the request that the controller started last on it, as the
	// active-validation-request annotation of the Node names it in the lifecycle-manager. The cache can lag the status
	// write that starts a request, or the write can fail after the test resources exist, so a claim keeps a second
	// request from the node until the cache shows the first one finished.
	claimsMu sync.Mutex
	claims   map[string]types.UID
}

// NewReconciler returns a Reconciler that reads and writes the ValidationRequests with cl, reads the API server with
// apiReader, and runs the tests in namespace. testObjects is the cache of the resources of the tests in namespace.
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

// SetupWithManager registers the controller with mgr.
func (r *Reconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(ctx, &v1alpha1.ValidationRequest{}, targetNodeField,
		func(obj client.Object) []string {
			return targetNodeNames(obj.(*v1alpha1.ValidationRequest))
		}); err != nil {
		return fmt.Errorf("failed to index the ValidationRequests by node: %w", err)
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

	// We need to reference the dynamic types from the templates of the ValidationTests. Normally, you can specify a
	// static type in Owns like this: Owns(&batchv1.Job{})
	for _, gvk := range r.Tests.gvks() {
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(gvk)
		// The test resources are only watched in the namespace of the attempts, from the cache of the test resources.
		controllerManager = controllerManager.WatchesRawSource(source.Kind(r.TestObjects, u,
			handler.TypedEnqueueRequestForOwner[*unstructured.Unstructured](mgr.GetScheme(), mgr.GetRESTMapper(),
				&v1alpha1.ValidationRequest{}, handler.OnlyControllerOwner())))
	}

	return controllerManager.Complete(r)
}

// nodeToValidationRequest queues the requests that target a deleted node by name and have not finished, as the
// lifecycle-manager of NVSentinel queues the requests of the validation session of the node.
func (r *Reconciler) nodeToValidationRequest(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &v1alpha1.ValidationRequestList{}
	if err := r.List(ctx, list, client.MatchingFields{targetNodeField: obj.GetName()}); err != nil {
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

// waitingRequests queues the pending requests that share a node with a request that changed: a request that ends, or
// that someone deletes, frees its nodes, as the removal of the active-validation-request annotation of a Node queues
// the requests of its validation session in the lifecycle-manager.
func (r *Reconciler) waitingRequests(ctx context.Context, obj client.Object) []reconcile.Request {
	changed, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil
	}

	var requests []reconcile.Request

	for _, node := range targetNodeNames(changed) {
		list := &v1alpha1.ValidationRequestList{}
		if err := r.List(ctx, list, client.MatchingFields{targetNodeField: node}); err != nil {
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

/*
Outside of controller start-up or a SyncPeriod, we expect the Reconcile function to be triggered by edge-based signals
for ValidationRequest, nodes, or test resources. This is configured above in SetupWithManager:
- ValidationRequest CREATE, UPDATE, and DELETE events will fire the reconciler, and also the reconciler of each pending
ValidationRequest that shares a node with it.
- Node DELETE events will fire the reconciler for each unfinished ValidationRequest that targets the node by name. This
is the signal that drives reconciling a ValidationRequest after one of its nodes is deleted, when the test resource on
the node does not change.
- Test resource CREATE, UPDATE, and DELETE events which have an OwnerReference for a ValidationRequest.

The only place where we rely on a level-based signal to trigger reconciling is to detect test timeouts where we specify
an explicit RequeueAfter time that is after the timeout of the test.

ValidationRequest phase transitions:
1. Init -> Pending -> Succeeded/Failed
2. Init -> Pending -> Running -> Succeeded/Failed

Init and Pending run in one pass, which writes the status once: with the phase that follows Pending, or with Pending
when a node blocks the request. The lifecycle-manager of NVSentinel writes Pending first, because a node can block a
pending request: a node that fails its readiness criteria, or that runs another request. The lifecycle controller has
no readiness criteria, so only a node that runs another request blocks a pending request.

TestGroup transitions within a ValidationRequest:
1. Without any retries: Pending -> Running -> Succeeded/Failed
2. With 1 retry: Pending -> Running -> Pending -> Running -> Succeeded/Failed
3. Built directly as Failed, if its test cannot run on its target (see buildInitialTestGroups).
4. Pending -> Failed/Succeeded with no attempts, if a deleted node drops it below its batch minimum before it starts.

There is no overall timeout applied to a ValidationRequest. Each attempt has the timeout of its test.

The request controls the resources of its attempts, so the garbage collector deletes them with the request, and the
request needs no finalizer.
*/
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var validationRequest v1alpha1.ValidationRequest
	if err := r.Get(ctx, req.NamespacedName, &validationRequest); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(fmt.Errorf("get ValidationRequest %q: %w", req.Name, err))
	}

	if !validationRequest.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	var (
		result ctrl.Result
		err    error
	)

	switch validationRequest.Status.Phase {
	case "":
		result, err = r.reconcileInit(ctx, &validationRequest)
	case v1alpha1.ValidationPhasePending:
		result, err = r.reconcilePending(ctx, &validationRequest, false)
	case v1alpha1.ValidationPhaseRunning:
		result, err = r.reconcileRunning(ctx, &validationRequest)
	case v1alpha1.ValidationPhaseSucceeded, v1alpha1.ValidationPhaseFailed:
		err = r.cleanupFinishedTestGroupObjects(ctx, &validationRequest)
	}

	// A pass that read the ValidationRequest from the cache before the cache had the last status write, for example
	// a pass that the creation of a test resource queued, fails its status write with a conflict and writes nothing.
	// It inherits the test resources that it found, as a retry does. The event of the newer ValidationRequest queues
	// the next pass.
	if apierrors.IsConflict(err) {
		klog.FromContext(ctx).V(2).Info("ValidationRequest changed during the pass; the next pass reads it",
			"error", err)

		return ctrl.Result{}, nil
	}

	return result, err
}

func (r *Reconciler) reconcileInit(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (ctrl.Result, error) {
	now := metav1.Now()
	validationRequest.Status.Phase = v1alpha1.ValidationPhasePending
	validationRequest.Status.StartTime = &now

	klog.FromContext(ctx).Info("ValidationRequest started", "trigger", validationRequest.Spec.Trigger,
		"nodes", targetNodeNames(validationRequest), "nodeGroups", nodeGroupTargets(validationRequest),
		"tests", validationRequest.Spec.Tests)

	return r.reconcilePending(ctx, validationRequest, true)
}

/*
What causes a pending ValidationRequest to transition to a terminal status (and never enter running)?
- If a given test cannot run on a target, the request will be failed (see buildInitialTestGroups). This includes a
test with a BatchMinimumNotMet failure and a BatchFailurePolicy of fail.
- If a given test has a BatchMinimumNotMet failure and the BatchFailurePolicy is ignore, the given test will be skipped.
- If all nodes are deleted, the entire request will be marked as successful (regardless of the BatchFailurePolicy).
- If all tests are skipped, the entire request will be marked as successful.

What happens if a node referenced in a pending ValidationRequest is deleted?
- The node will be skipped and removed from consideration.

What keeps a ValidationRequest pending?
- Another ValidationRequest runs on one of its nodes: a node runs one request at a time. The request waits, with no
timeout, and the end or the deletion of the other request queues it. initializing is true for the first pass, which
records the phase Pending of a request that waits.
*/
func (r *Reconciler) reconcilePending(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, initializing bool) (ctrl.Result, error) {
	existingNodes, deletedNodes, err := r.classifyPendingNodes(ctx, validationRequest)
	if err != nil {
		return ctrl.Result{}, err
	}

	holder, err := r.nodeHolder(ctx, validationRequest, existingNodes)
	if err != nil {
		return ctrl.Result{}, err
	}

	if holder != "" {
		klog.FromContext(ctx).Info("Node claimed by another validation request, waiting",
			"activeValidationRequest", holder)

		if initializing {
			if err := r.Status().Update(ctx, validationRequest); err != nil {
				return ctrl.Result{}, fmt.Errorf("update ValidationRequest %q status to pending: %w",
					validationRequest.Name, err)
			}
		}

		return ctrl.Result{}, nil
	}

	// If every node has been deleted, mark the request as successful
	if len(existingNodes) == 0 && len(nodeGroupTargets(validationRequest)) == 0 {
		return r.completeValidationRequest(ctx, validationRequest, v1alpha1.ValidationPhaseSucceeded, deletedNodes, nil)
	}

	testGroups, failedGroupsPresent, skippedTests := buildInitialTestGroups(validationRequest, r.Tests, existingNodes)

	if len(skippedTests) > 0 {
		klog.FromContext(ctx).Info("Skipping tests: batch minimum not met and BatchFailurePolicy is ignore",
			"tests", skippedTests)
	}

	// If all tests are skipped from BatchMinimumNotMet failures but all tests specify a BatchFailurePolicy of ignore,
	// mark the request as successful
	if len(testGroups) == 0 {
		return r.completeValidationRequest(ctx, validationRequest, v1alpha1.ValidationPhaseSucceeded, deletedNodes,
			skippedTests)
	}

	validationRequest.Status.TestGroups = testGroups

	// If there's at least 1 test that cannot run on a target, mark the request as failed
	if failedGroupsPresent {
		return r.completeValidationRequest(ctx, validationRequest, v1alpha1.ValidationPhaseFailed, deletedNodes,
			skippedTests)
	}

	// If we have at least 1 existing node and there's at least 1 test which has not been skipped, mark the
	// request as running and start the eligible TestGroups.
	return r.transitionValidationRequestToRunning(ctx, validationRequest, deletedNodes, skippedTests)
}

func (r *Reconciler) classifyPendingNodes(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (existingNodes map[string]bool, deletedNodes []string, err error) {
	nodes := targetNodeNames(validationRequest)
	existingNodes = make(map[string]bool, len(nodes))

	for _, name := range nodes {
		exists, err := r.nodeExists(ctx, name)
		if err != nil {
			return nil, nil, err
		}

		if !exists {
			// Deleted nodes will be marked as skipped
			deletedNodes = append(deletedNodes, name)

			continue
		}

		existingNodes[name] = true
	}

	return existingNodes, deletedNodes, nil
}

/*
A given ValidationRequest will be marked as Succeeded if all TestGroups are marked as Succeeded, or if any Failed
TestGroups only cover nodes that have all been skipped (see terminalPhase and allNodesSkipped below).
- TestGroups can run concurrently if they have no overlapping nodes. The lifecycle-manager of NVSentinel also limits
the number of running TestGroups with its maxConcurrentGroups setting. The lifecycle controller has no cluster-wide
setting, so it starts every TestGroup whose node is free.
- A failed TestGroup will block any pending TestGroup from starting. Any existing running TestGroup will be allowed to
complete. A TestGroup will only be marked as failed after all retries are exhausted for retryable failures. See the
section below for what causes TestGroup failures and which are retryable.
- A TestGroup that ends records the result of its test on its target in the request: its outcome, and what the test
reported.

What causes a running ValidationRequest to fail?
- If any individual TestGroup is marked as Failed.
- Any TestGroup failure that can be retried will cause the TestGroup to transition from Running -> Pending.
- If the failure is not retryable or if all retries have been exhausted, we will transition from Running -> Failed.
- Completed attempts have their test resources deleted only after the ValidationRequest status, including the new
TestGroup phase, has been persisted. Cleanup failures are retried on the next reconcile, including when the
ValidationRequest has already reached a terminal phase.
- Retryable failures: TestFailed, TestTimeout, NodeDeleted
- BatchMinimumNotMet is never a Running TestGroup's failure reason. It can only occur while a ValidationRequest is
pending, during buildInitialTestGroups. Once running, a deleted node that drops a TestGroup below its batch minimum
still records NodeDeleted as the attempt's failure reason, even though the resulting TestGroup phase may be Failed. In
this sense, BatchMinimumNotMet is a non-retryable failure.

What causes a running ValidationRequest to be blocked (meaning that a TestGroup is stuck pending)?
- A node referenced in the TestGroup overlaps with a running TestGroup. This period is bounded by the test timeout
which ensures groups make progress.
- A previous TestGroup attempt has a resource stuck deleting. This could be caused by foregroundDeletion waiting on
child resources to be deleted, custom finalizers, or a delay in pod deletion.
- A node referenced in the TestGroup overlaps with a different pending TestGroup that is blocked for the reason above
(its previous attempt's resource is stuck deleting). In other words, the pending TestGroup with the stuck deleting
resource will block other TestGroups which reference a subset of the same nodes (so it behaves as if its status
was running).
- Note that we check if nodes are deleted prior to starting new TestGroups so it's possible that a pending
TestGroup is marked as Failed without ever starting an attempt, if removing its deleted nodes drops it below the
minimum required for a test with a BatchFailurePolicy of fail. No attempt is created in this case, so no failure
reason (NodeDeleted or otherwise) is recorded, only the TestGroup phase is set to Failed.

What happens if a node referenced in a running ValidationRequest is deleted?
- Any Running TestGroup will have its attempt marked as Failed due to a NodeDeleted error.
- The node will be moved to the skipped section on the ValidationRequest and we will always re-evaluate the node
minimums for each of its tests. A TestGroup has one node, so a deleted node always drops it below its minimum.
- If the BatchFailurePolicy is fail, the TestGroup will be marked as Failed (with a failure reason of NodeDeleted)
which will result in the overall request failing, unless all of its nodes were deleted.
- If the BatchFailurePolicy is ignore, the test will be skipped, and the TestGroup will be marked as Successful.
*/
func (r *Reconciler) reconcileRunning(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (ctrl.Result, error) {
	hasFailedTestGroups, hasRunningTestGroups, hasPendingTestGroups, err := r.reconcileTestGroups(ctx, validationRequest)
	if err != nil {
		r.cleanupAfterReconcileFailure(ctx, validationRequest.Name)

		return ctrl.Result{}, err
	}

	// Only start new TestGroups if we don't have failed TestGroups
	if !hasFailedTestGroups {
		if err := r.startPendingTestGroups(ctx, validationRequest); err != nil {
			// Finished attempts must still be persisted and cleaned up, since their test resources may be the
			// reason a new one cannot be created (for example an object count quota).
			return ctrl.Result{}, errors.Join(err, r.persistAndCleanup(ctx, validationRequest, "after start failure"))
		}
	}

	// A ValidationRequest is considered terminal if it has no running TestGroups and if it has either:
	// 1. It has no pending TestGroups
	// 2. It has pending TestGroups but there's at least 1 failed TestGroup
	// Note that if we discover a failed TestGroup, we'll allow any running test group to complete before marking the
	// ValidationRequest with a terminal status.
	allTerminal := !hasRunningTestGroups && (!hasPendingTestGroups || hasFailedTestGroups)

	if allTerminal {
		phase := terminalPhase(hasFailedTestGroups, validationRequest)

		return r.completeValidationRequest(ctx, validationRequest, phase, nil, nil)
	}

	if err := r.persistAndCleanup(ctx, validationRequest, "while running"); err != nil {
		return ctrl.Result{}, err
	}

	// This is our only level-based re-queue which allows us to catch TestTimeout failures for TestGroups.
	if next := r.getNextTestGroupTimeout(validationRequest); next > 0 {
		return ctrl.Result{RequeueAfter: next}, nil
	}

	return ctrl.Result{}, nil
}

// cleanupAfterReconcileFailure cleans up attempts that an earlier reconcile already persisted, so that a failure while
// reconciling one running TestGroup does not block cleanup for the other TestGroups. Errors are only logged because the
// caller returns the reconcile error.
func (r *Reconciler) cleanupAfterReconcileFailure(ctx context.Context, validationRequestName string) {
	if err := r.cleanupPersistedTestGroupObjects(ctx, validationRequestName); err != nil {
		klog.FromContext(ctx).Error(err, "Failed to clean up finished TestGroup objects")
	}
}

// persistAndCleanup persists the attempt results before deleting the test resources of finished attempts. Nothing is
// deleted if the status update fails.
func (r *Reconciler) persistAndCleanup(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, stage string) error {
	if err := r.Status().Update(ctx, validationRequest); err != nil {
		return fmt.Errorf("update ValidationRequest %q status %s: %w", validationRequest.Name, stage, err)
	}

	return r.cleanupFinishedTestGroupObjects(ctx, validationRequest)
}

// completeValidationRequest writes the terminal phase, with the results of the finished attempts, and then deletes
// the test resources of the finished attempts.
func (r *Reconciler) completeValidationRequest(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, phase v1alpha1.ValidationPhase,
	skippedNodes, skippedTests []string) (ctrl.Result, error) {
	validationRequest.Status.Skipped = buildSkippedStatus(validationRequest.Status.Skipped, skippedNodes, skippedTests)

	now := metav1.Now()
	validationRequest.Status.Phase = phase
	validationRequest.Status.CompletionTime = &now

	if err := r.Status().Update(ctx, validationRequest); err != nil {
		return ctrl.Result{}, fmt.Errorf("update ValidationRequest %q status to %s: %w",
			validationRequest.Name, phase, err)
	}

	var skippedNodeNames, skippedTestNames []string
	if validationRequest.Status.Skipped != nil {
		skippedNodeNames = validationRequest.Status.Skipped.Nodes
		skippedTestNames = validationRequest.Status.Skipped.Tests
	}

	klog.FromContext(ctx).Info("ValidationRequest completed", "phase", phase, "skippedNodes", skippedNodeNames,
		"skippedTests", skippedTestNames, "results", len(validationRequest.Status.Results))

	return ctrl.Result{}, r.cleanupFinishedTestGroupObjects(ctx, validationRequest)
}

func (r *Reconciler) transitionValidationRequestToRunning(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, deletedNodes []string, skippedTests []string) (ctrl.Result, error) {
	validationRequest.Status.Phase = v1alpha1.ValidationPhaseRunning
	validationRequest.Status.Skipped = buildSkippedStatus(validationRequest.Status.Skipped, deletedNodes, skippedTests)

	// The request claims its nodes before it creates the resources of its tests, as the lifecycle-manager sets the
	// active-validation-request annotation first.
	r.claim(validationRequest)

	if err := r.startPendingTestGroups(ctx, validationRequest); err != nil {
		return ctrl.Result{}, err
	}

	// If we successfully create a TestGroup resource but fail to update the ValidationRequest to track that object, we'll
	// discover the object already exists because we use fixed resource naming per TestGroup attempt. In this case,
	// we'll inherit the existing resource on the re-queue and retry the status update for the already-existing object.
	if err := r.Status().Update(ctx, validationRequest); err != nil {
		return ctrl.Result{}, fmt.Errorf("update ValidationRequest %q status to running: %w",
			validationRequest.Name, err)
	}

	return ctrl.Result{}, nil
}

// nodeHolder returns another request that runs on one of nodes, as the active-validation-request annotation of the
// Node names it in the lifecycle-manager, or "" when the nodes are free. It reads the requests from the cache, and the
// claims of the controller cover a request that a pass started and that the cache does not show as running.
func (r *Reconciler) nodeHolder(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	nodes map[string]bool) (string, error) {
	for _, node := range slices.Sorted(maps.Keys(nodes)) {
		list := &v1alpha1.ValidationRequestList{}
		if err := r.List(ctx, list, client.MatchingFields{targetNodeField: node}); err != nil {
			return "", fmt.Errorf("list the ValidationRequests of node %q: %w", node, err)
		}

		claimed := r.claimOf(node)

		for _, other := range list.Items {
			if other.UID == validationRequest.UID || other.DeletionTimestamp != nil {
				continue
			}

			switch other.Status.Phase {
			case v1alpha1.ValidationPhaseRunning:
				return other.Name, nil
			case v1alpha1.ValidationPhaseSucceeded, v1alpha1.ValidationPhaseFailed:
			default:
				if other.UID == claimed {
					return other.Name, nil
				}
			}
		}
	}

	return "", nil
}

// claim records that the request runs on its nodes.
func (r *Reconciler) claim(validationRequest *v1alpha1.ValidationRequest) {
	r.claimsMu.Lock()
	defer r.claimsMu.Unlock()

	for _, node := range targetNodeNames(validationRequest) {
		r.claims[node] = validationRequest.UID
	}
}

// claimOf returns the UID of the request that the controller started last on node.
func (r *Reconciler) claimOf(node string) types.UID {
	r.claimsMu.Lock()
	defer r.claimsMu.Unlock()

	return r.claims[node]
}

func (r *Reconciler) reconcileTestGroups(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (hasFailed, hasRunning, hasPending bool, err error) {
	for i := range validationRequest.Status.TestGroups {
		currentTestGroup := &validationRequest.Status.TestGroups[i]
		// It's possible we keep a running TestGroup running, move to failed, or move to pending. As a result, we should
		// call reconcileRunningTestGroup prior to checking its current phase.
		if currentTestGroup.Phase == v1alpha1.ValidationPhaseRunning {
			if err := r.reconcileRunningTestGroup(ctx, validationRequest, currentTestGroup); err != nil {
				return false, false, false, err
			}
		}

		switch currentTestGroup.Phase {
		case v1alpha1.ValidationPhaseFailed:
			hasFailed = true
		case v1alpha1.ValidationPhaseRunning:
			hasRunning = true
		case v1alpha1.ValidationPhasePending:
			hasPending = true
		case v1alpha1.ValidationPhaseSucceeded:
		}
	}

	return hasFailed, hasRunning, hasPending, nil
}

func (r *Reconciler) reconcileRunningTestGroup(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, currentTestGroup *v1alpha1.TestGroupStatus) error {
	testGroupAttempt := &currentTestGroup.Attempts[len(currentTestGroup.Attempts)-1]

	testConfigForGroup, unsupported := r.testOf(currentTestGroup)
	if testConfigForGroup == nil || unsupported != "" {
		// The test changed after the attempt started, and the controller started again. It cannot read the state
		// of the attempt.
		return r.finalizeTestGroupAttempt(ctx, validationRequest, currentTestGroup, testGroupAttempt,
			v1alpha1.ValidationPhaseFailed, v1alpha1.ValidationPhaseFailed, v1alpha1.ValidationFailureTestFailed, nil,
			testReport{outcome: v1alpha1.ValidationOutcomeUnknown, message: unsupported})
	}

	timeout := testConfigForGroup.timeout()
	timedOut := timeout > 0 && time.Since(testGroupAttempt.StartTime.Time) >= timeout

	newTestGroupPhaseIfAttemptFailed := newTestGroupPhaseAfterAttempt(len(currentTestGroup.Attempts),
		int(testConfigForGroup.spec.Retries))

	deletedNodes, err := r.fetchDeletedNodes(ctx, currentTestGroup)
	if err != nil {
		return fmt.Errorf("checking group nodes: %w", err)
	}

	testGroupObjectSucceeded, testGroupObjectFailed, report, err := r.checkAttemptObjectStatus(ctx,
		validationRequest, testConfigForGroup, testGroupAttempt.ObjectName)
	if err != nil {
		return err
	}

	var failedNodes []string

	var newGroupPhase, attemptPhase v1alpha1.ValidationPhase

	var attemptFailureReason v1alpha1.ValidationFailureReason

	// Ordering of checks:
	// 1. NodeDeleted must be checked first. If the deleted nodes cause us to drop below MinimumNodesPerBatch and the
	// BatchFailurePolicy is ignore, we will mark the overall TestGroup as successful. In other words, the deleted
	// nodes case is the only case where a failed attempt could result in the TestGroup phase transitioning to
	// successful rather than failed or back to pending. Note that a BatchMinimumNotMet failure reason is not possible
	// for any TestGroup after the ValidationRequest transitions to running and this reason will only be reflected
	// during buildInitialTestGroups. As a result, any running or pending TestGroup that encounters a deleted node will
	// show the NodeDeleted reason regardless of the batch failure policy.
	// 2. Succeeded must be checked before TestTimeout. TestTimeout failures occur when the duration between the
	// attempt's start time and the current time is greater than the timeout of the test. Reconciling delays could
	// result in a duration that exceeds the timeout even if the TestGroup attempt completed successfully within the
	// timeout.
	switch {
	case len(deletedNodes) > 0:
		failedNodes = deletedNodes
		newGroupPhase = removeDeletedNodesFromTestGroup(ctx, validationRequest, currentTestGroup, deletedNodes, r.Tests)
		attemptPhase = v1alpha1.ValidationPhaseFailed
		attemptFailureReason = v1alpha1.ValidationFailureNodeDeleted
		report = testReport{outcome: v1alpha1.ValidationOutcomeUnknown, message: "the node was deleted"}
	case testGroupObjectSucceeded:
		newGroupPhase = v1alpha1.ValidationPhaseSucceeded
		attemptPhase = v1alpha1.ValidationPhaseSucceeded
	case timedOut:
		newGroupPhase = newTestGroupPhaseIfAttemptFailed
		attemptPhase = v1alpha1.ValidationPhaseFailed
		attemptFailureReason = v1alpha1.ValidationFailureTestTimeout
		report = testReport{outcome: v1alpha1.ValidationOutcomeFailed,
			message: fmt.Sprintf("the test did not finish in %s", timeout)}
	case testGroupObjectFailed:
		newGroupPhase = newTestGroupPhaseIfAttemptFailed
		attemptPhase = v1alpha1.ValidationPhaseFailed
		attemptFailureReason = v1alpha1.ValidationFailureTestFailed
	default:
		return nil
	}

	return r.finalizeTestGroupAttempt(ctx, validationRequest, currentTestGroup, testGroupAttempt, newGroupPhase,
		attemptPhase, attemptFailureReason, failedNodes, report)
}

// checkAttemptObjectStatus reads the test resource status of an attempt. A missing test resource reads as a
// failure, but it is also what a finished and cleaned up attempt looks like, so a failure is only reported if the
// ValidationRequest is current.
func (r *Reconciler) checkAttemptObjectStatus(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, testCfg *test,
	objectName string) (bool, bool, testReport, error) {
	succeeded, failed, report, err := r.checkTestGroupObjectStatus(ctx, testCfg, objectName)
	if err != nil {
		return false, false, testReport{}, fmt.Errorf("checking test resource: %w", err)
	}

	if failed {
		if err := r.checkValidationRequestIsCurrent(ctx, validationRequest); err != nil {
			return false, false, testReport{}, err
		}
	}

	return succeeded, failed, report, nil
}

// finalizeTestGroupAttempt ends the attempt of the test group. When the test group ends, it records the result of
// its test: the report of a passed attempt, or of the last failed attempt. A test group that succeeds because its
// test was skipped records no result.
func (r *Reconciler) finalizeTestGroupAttempt(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	currentTestGroup *v1alpha1.TestGroupStatus, testGroupAttempt *v1alpha1.AttemptStatus,
	newGroupPhase, attemptPhase v1alpha1.ValidationPhase, attemptFailureReason v1alpha1.ValidationFailureReason,
	failedNodes []string, report testReport) error {
	currentTestGroup.Phase = newGroupPhase
	testGroupAttempt.Phase = attemptPhase
	testGroupAttempt.FailureReason = attemptFailureReason
	now := metav1.Now()
	testGroupAttempt.EndTime = &now
	testGroupAttempt.FailedNodes = failedNodes

	if newGroupPhase == v1alpha1.ValidationPhaseFailed || attemptPhase == v1alpha1.ValidationPhaseSucceeded {
		recordResults(validationRequest, currentTestGroup, report)
	}

	klog.FromContext(ctx).Info("TestGroup attempt finished", "testGroup", currentTestGroup.Name,
		"target", currentTestGroup.Target, "phase", attemptPhase, "failureReason", attemptFailureReason,
		"failedNodes", failedNodes, "outcome", report.outcome, "groupPhase", newGroupPhase)

	return nil
}

// checkValidationRequestIsCurrent does a live read to reject a cached ValidationRequest that is behind the API server.
// Acting on one could fail an attempt that already passed and create an untracked retry object before the status
// write conflicts.
func (r *Reconciler) checkValidationRequestIsCurrent(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	var live v1alpha1.ValidationRequest
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(validationRequest), &live); err != nil {
		return fmt.Errorf("get ValidationRequest %q: %w", validationRequest.Name, err)
	}

	if live.ResourceVersion != validationRequest.ResourceVersion {
		return fmt.Errorf("ValidationRequest %q is stale: read resourceVersion %s, current is %s",
			validationRequest.Name, validationRequest.ResourceVersion, live.ResourceVersion)
	}

	return nil
}

// cleanupPersistedTestGroupObjects cleans up using the ValidationRequest as stored in the API server, so it only acts
// on attempt results that are already durable.
func (r *Reconciler) cleanupPersistedTestGroupObjects(ctx context.Context, name string) error {
	var persisted v1alpha1.ValidationRequest
	if err := r.Get(ctx, client.ObjectKey{Name: name}, &persisted); err != nil {
		return client.IgnoreNotFound(fmt.Errorf("get ValidationRequest %q: %w", name, err))
	}

	return r.cleanupFinishedTestGroupObjects(ctx, &persisted)
}

// cleanupFinishedTestGroupObjects runs only after attempt status has been persisted. Keeping the
// test resource until then lets a reconcile retry recover its result after a status conflict.
func (r *Reconciler) cleanupFinishedTestGroupObjects(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	for i := range validationRequest.Status.TestGroups {
		group := &validationRequest.Status.TestGroups[i]
		if len(group.Attempts) == 0 {
			continue
		}

		attempt := group.Attempts[len(group.Attempts)-1]
		if attempt.ObjectName == "" ||
			(attempt.Phase != v1alpha1.ValidationPhaseSucceeded && attempt.Phase != v1alpha1.ValidationPhaseFailed) {
			continue
		}

		// A test that the controller cannot run has no kind to look the object up with. The ValidationRequest owns
		// the object, so owner garbage collection removes it.
		testCfg, unsupported := r.testOf(group)
		if testCfg == nil || unsupported != "" {
			continue
		}

		deleted, err := r.checkTestGroupObjectDeleted(ctx, testCfg, attempt.ObjectName)
		if err != nil {
			return err
		}

		if !deleted {
			if err := r.deleteTestGroupObject(ctx, testCfg, attempt.ObjectName); err != nil {
				return err
			}
		}
	}

	return nil
}

func (r *Reconciler) startPendingTestGroups(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	runningTestGroupNodes := make(map[string]bool)

	var pendingTestGroups []int

	for i, currentTestGroup := range validationRequest.Status.TestGroups {
		switch currentTestGroup.Phase {
		case v1alpha1.ValidationPhaseRunning:
			for _, n := range currentTestGroup.Nodes {
				runningTestGroupNodes[n] = true
			}
		case v1alpha1.ValidationPhasePending:
			pendingTestGroups = append(pendingTestGroups, i)
		case v1alpha1.ValidationPhaseSucceeded, v1alpha1.ValidationPhaseFailed:
		}
	}

	for _, pendingGroupIndex := range pendingTestGroups {
		currentPendingTestGroup := &validationRequest.Status.TestGroups[pendingGroupIndex]

		if _, err := r.startPendingTestGroup(ctx, validationRequest, currentPendingTestGroup,
			runningTestGroupNodes); err != nil {
			return err
		}
	}

	return nil
}

func (r *Reconciler) startPendingTestGroup(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, currentPendingTestGroup *v1alpha1.TestGroupStatus,
	runningTestGroupNodes map[string]bool) (bool, error) {
	for _, n := range currentPendingTestGroup.Nodes {
		if runningTestGroupNodes[n] {
			return false, nil
		}
	}

	isBlocked, blockedByPendingDeletion, err := r.checkPendingTestGroupBlocked(ctx, validationRequest,
		currentPendingTestGroup)
	if err != nil {
		return false, err
	}

	if isBlocked {
		if blockedByPendingDeletion {
			for _, n := range currentPendingTestGroup.Nodes {
				runningTestGroupNodes[n] = true
			}
		}

		return false, nil
	}

	testCfg, unsupported := r.testOf(currentPendingTestGroup)
	if testCfg == nil || unsupported != "" {
		// The test changed after the request started, and the controller started again.
		currentPendingTestGroup.Phase = v1alpha1.ValidationPhaseFailed
		recordResults(validationRequest, currentPendingTestGroup,
			testReport{outcome: v1alpha1.ValidationOutcomeUnknown, message: unsupported})

		return false, nil
	}

	objectName := attemptObjectName(validationRequest.Name, currentPendingTestGroup.Name,
		len(currentPendingTestGroup.Attempts)+1)
	if err := r.createTestGroupObject(ctx, validationRequest, currentPendingTestGroup, testCfg,
		objectName); err != nil {
		return false, fmt.Errorf("creating test resource for group %q: %w", currentPendingTestGroup.Name, err)
	}

	klog.FromContext(ctx).Info("TestGroup running", "testGroup", currentPendingTestGroup.Name,
		"kind", testCfg.gvk.Kind, "object", objectName, "tests", currentPendingTestGroup.Tests,
		"nodes", currentPendingTestGroup.Nodes, "attempt", len(currentPendingTestGroup.Attempts)+1)

	now := metav1.Now()
	currentPendingTestGroup.Attempts = append(currentPendingTestGroup.Attempts, v1alpha1.AttemptStatus{
		ObjectName: objectName,
		Phase:      v1alpha1.ValidationPhaseRunning,
		StartTime:  &now,
	})
	currentPendingTestGroup.Phase = v1alpha1.ValidationPhaseRunning

	for _, n := range currentPendingTestGroup.Nodes {
		runningTestGroupNodes[n] = true
	}

	return true, nil
}

func (r *Reconciler) checkPendingTestGroupBlocked(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest,
	currentPendingTestGroup *v1alpha1.TestGroupStatus) (blocked, blockedByPendingDeletion bool, err error) {
	deletedNodes, err := r.fetchDeletedNodes(ctx, currentPendingTestGroup)
	if err != nil {
		return false, false, fmt.Errorf("checking group nodes for %q: %w", currentPendingTestGroup.Name, err)
	}

	if len(deletedNodes) > 0 {
		nextPhase := removeDeletedNodesFromTestGroup(ctx, validationRequest, currentPendingTestGroup, deletedNodes,
			r.Tests)
		if nextPhase == v1alpha1.ValidationPhaseFailed {
			recordResults(validationRequest, currentPendingTestGroup,
				testReport{outcome: v1alpha1.ValidationOutcomeUnknown, message: "the node was deleted"})
		}

		if nextPhase != v1alpha1.ValidationPhasePending {
			return true, false, nil
		}
	}

	if len(currentPendingTestGroup.Attempts) > 0 {
		previousAttempt := currentPendingTestGroup.Attempts[len(currentPendingTestGroup.Attempts)-1]

		testCfg, unsupported := r.testOf(currentPendingTestGroup)
		if testCfg == nil || unsupported != "" {
			return false, false, nil
		}

		deleted, err := r.checkTestGroupObjectDeleted(ctx, testCfg, previousAttempt.ObjectName)
		if err != nil {
			return false, false, fmt.Errorf("checking previous attempt %q is deleted: %w", previousAttempt.ObjectName, err)
		}

		blockedByPendingDeletion = !deleted
	}

	return blockedByPendingDeletion, blockedByPendingDeletion, nil
}

func terminalPhase(hasFailedTestGroups bool, validationRequest *v1alpha1.ValidationRequest) v1alpha1.ValidationPhase {
	if hasFailedTestGroups && !allNodesSkipped(validationRequest) {
		return v1alpha1.ValidationPhaseFailed
	}

	return v1alpha1.ValidationPhaseSucceeded
}

func (r *Reconciler) getNextTestGroupTimeout(
	validationRequest *v1alpha1.ValidationRequest) time.Duration {
	var nextTestGroupTimeout time.Duration

	for _, currentTestGroup := range validationRequest.Status.TestGroups {
		remaining := r.testGroupTimeoutRemaining(currentTestGroup)
		if remaining > 0 && (nextTestGroupTimeout == 0 || remaining < nextTestGroupTimeout) {
			nextTestGroupTimeout = remaining
		}
	}

	return nextTestGroupTimeout
}

func (r *Reconciler) testGroupTimeoutRemaining(g v1alpha1.TestGroupStatus) time.Duration {
	if g.Phase != v1alpha1.ValidationPhaseRunning {
		return 0
	}

	testCfg, _ := r.testOf(&g)
	if testCfg == nil || testCfg.timeout() <= 0 {
		return 0
	}

	timeout := testCfg.timeout()

	attempt := g.Attempts[len(g.Attempts)-1]

	remaining := time.Until(attempt.StartTime.Add(timeout))
	if remaining <= 0 {
		remaining = time.Second
	}

	return remaining
}

// testOf returns the test of group, and why the controller cannot run it. A test group has one test.
func (r *Reconciler) testOf(group *v1alpha1.TestGroupStatus) (*test, string) {
	if len(group.Tests) == 0 {
		return nil, fmt.Sprintf("test group %s has no test", group.Name)
	}

	return r.Tests.get(group.Tests[0])
}

func (r *Reconciler) fetchDeletedNodes(ctx context.Context, g *v1alpha1.TestGroupStatus) ([]string, error) {
	var deletedNodes []string

	for _, nodeName := range g.Nodes {
		exists, err := r.nodeExists(ctx, nodeName)
		if err != nil {
			return nil, err
		}

		if !exists {
			deletedNodes = append(deletedNodes, nodeName)
		}
	}

	return deletedNodes, nil
}

// nodeExists reports whether the node exists. It reads the cache, and confirms a missing node with the API server,
// because the cache can lag a node that just joined the cluster.
func (r *Reconciler) nodeExists(ctx context.Context, name string) (bool, error) {
	var node corev1.Node

	err := r.Get(ctx, client.ObjectKey{Name: name}, &node)
	if apierrors.IsNotFound(err) {
		err = r.APIReader.Get(ctx, client.ObjectKey{Name: name}, &node)
	}

	if apierrors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("get node %q: %w", name, err)
	}

	return true, nil
}
