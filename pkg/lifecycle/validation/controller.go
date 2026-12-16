// Package validation implements the validation controller of the lifecycle stage. It ports the ValidationRequest
// controller of the lifecycle-manager of NVSentinel. The controller runs the tests of each ValidationRequest, and
// records the outcome of each test on each node. A node runs one request at a time, and a test runs on one node at a
// time. The template of a ValidationTest is a Job or a Pod, which this controller runs, or the custom resource of a
// Kubernetes-native test runner. The controller of the test runner runs that custom resource.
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// Name is the name of the controller in the logs and the metrics.
const Name = "validation"

// Reconciler reconciles the ValidationRequests.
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
	// that starts a request, and that write can fail after the test resources exist. So the claim keeps a second
	// request off the node until the cache shows that the first request finished.
	claimsMu sync.Mutex
	claims   map[string]types.UID
}

// NewReconciler returns a Reconciler that reads and writes the requests with cl, and reads the API server with
// apiReader. It runs the tests in namespace, and testObjects is the cache of the test resources in namespace.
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

	return controllerManager.Complete(r)
}

// nodeToValidationRequest queues the unfinished requests that target the deleted node by name.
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

// Reconcile runs one pass on a ValidationRequest. A change of the request, of its test resources, or of another
// request on its nodes queues a pass. The deletion of a Node that the request names also queues a pass. The only
// level-based trigger is the requeue at the timeout of a running attempt. The request has no timeout of its own.
//
// The phases:
//   - request: "" -> Pending -> Running -> Succeeded or Failed, or Pending -> Succeeded or Failed;
//   - test group: Pending -> Running -> Succeeded or Failed, and Running -> Pending for each retry.
//
// The request controls its test resources, so the garbage collector deletes them with the request. The request needs
// no finalizer.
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

	// A pass that read a stale request from the cache gets a conflict on its status write, and writes nothing. The
	// event of the newer request queues the next pass, which adopts the test resources of this pass.
	if apierrors.IsConflict(err) {
		klog.FromContext(ctx).V(2).Info("ValidationRequest changed during the pass; the next pass reads it",
			"error", err)

		return ctrl.Result{}, nil
	}

	return result, err
}

// reconcileInit starts a new request, and runs its Pending phase in the same pass. So the pass writes the status once:
// with the phase after Pending, or with Pending when another request holds a node.
func (r *Reconciler) reconcileInit(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (ctrl.Result, error) {
	now := metav1.Now()
	validationRequest.Status.Phase = v1alpha1.ValidationPhasePending
	validationRequest.Status.StartTime = &now

	klog.FromContext(ctx).Info("ValidationRequest started", "trigger", validationRequest.Spec.Trigger,
		"nodes", validationRequest.TargetNodeNames(), "nodeGroups", nodeGroupTargets(validationRequest),
		"tests", validationRequest.Spec.Tests)

	return r.reconcilePending(ctx, validationRequest, true)
}

// reconcilePending builds the test groups of a pending request, and starts them. The request skips its deleted nodes.
// It ends with no Running phase when:
//   - none of its nodes exists: it succeeds, whatever the BatchFailurePolicy;
//   - the request skips every test for its batch minimum: it succeeds;
//   - a test cannot run on a target: it fails (see [buildInitialTestGroups]).
//
// The request stays Pending, with no timeout, while another request holds one of its nodes. The end or the deletion of
// that request queues it again. `initializing` is true in the first pass, which writes the phase Pending.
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
		return r.keepPending(ctx, validationRequest, holder, initializing)
	}

	if len(existingNodes) == 0 && len(nodeGroupTargets(validationRequest)) == 0 {
		return r.completeValidationRequest(ctx, validationRequest, v1alpha1.ValidationPhaseSucceeded, deletedNodes, nil)
	}

	testGroups, failedGroupsPresent, skippedTests := buildInitialTestGroups(validationRequest, r.Tests, existingNodes)

	if len(skippedTests) > 0 {
		klog.FromContext(ctx).Info("Skipping tests: batch minimum not met and BatchFailurePolicy is ignore",
			"tests", skippedTests)
	}

	if len(testGroups) == 0 {
		return r.completeValidationRequest(ctx, validationRequest, v1alpha1.ValidationPhaseSucceeded, deletedNodes,
			skippedTests)
	}

	validationRequest.Status.TestGroups = testGroups

	if failedGroupsPresent {
		return r.completeValidationRequest(ctx, validationRequest, v1alpha1.ValidationPhaseFailed, deletedNodes,
			skippedTests)
	}

	return r.transitionValidationRequestToRunning(ctx, validationRequest, deletedNodes, skippedTests)
}

// keepPending leaves the request Pending while the request holder runs on one of its nodes. In the first pass, it
// writes the phase Pending.
func (r *Reconciler) keepPending(ctx context.Context, validationRequest *v1alpha1.ValidationRequest, holder string,
	initializing bool) (ctrl.Result, error) {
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

// classifyPendingNodes splits the target nodes of the request into the nodes that exist and the deleted nodes.
func (r *Reconciler) classifyPendingNodes(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (existingNodes map[string]bool, deletedNodes []string, err error) {
	nodes := validationRequest.TargetNodeNames()
	existingNodes = make(map[string]bool, len(nodes))

	for _, name := range nodes {
		exists, err := r.nodeExists(ctx, name)
		if err != nil {
			return nil, nil, err
		}

		if !exists {
			deletedNodes = append(deletedNodes, name)

			continue
		}

		existingNodes[name] = true
	}

	return existingNodes, deletedNodes, nil
}

// reconcileRunning updates the running test groups, and starts each pending test group whose node is free. The
// lifecycle-manager also limits the number of running test groups with maxConcurrentGroups. This controller has no
// such limit. After a test group fails, no other test group starts.
//
// The request ends when no test group runs, and no test group is pending or one failed. It fails when a test group
// failed, unless the request skipped all of its nodes. The status write comes before the deletion of the test resources
// of finished attempts. A failed deletion runs again in the next pass, also after the request ends.
func (r *Reconciler) reconcileRunning(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (ctrl.Result, error) {
	hasFailedTestGroups, hasRunningTestGroups, hasPendingTestGroups, err := r.reconcileTestGroups(ctx, validationRequest)
	if err != nil {
		r.cleanupAfterReconcileFailure(ctx, validationRequest.Name)

		return ctrl.Result{}, err
	}

	if !hasFailedTestGroups {
		if err := r.startPendingTestGroups(ctx, validationRequest); err != nil {
			// Write the finished attempts and delete their test resources anyway. Those test resources can be the
			// cause of the failure, for example through an object count quota.
			return ctrl.Result{}, errors.Join(err, r.persistAndCleanup(ctx, validationRequest, "after start failure"))
		}
	}

	allTerminal := !hasRunningTestGroups && (!hasPendingTestGroups || hasFailedTestGroups)

	if allTerminal {
		phase := terminalPhase(hasFailedTestGroups, validationRequest)

		return r.completeValidationRequest(ctx, validationRequest, phase, nil, nil)
	}

	if err := r.persistAndCleanup(ctx, validationRequest, "while running"); err != nil {
		return ctrl.Result{}, err
	}

	// The requeue catches the timeout of a running attempt.
	if next := r.getNextTestGroupTimeout(validationRequest); next > 0 {
		return ctrl.Result{RequeueAfter: next}, nil
	}

	return ctrl.Result{}, nil
}

// cleanupAfterReconcileFailure deletes the test resources of the finished attempts that an earlier pass wrote. So a
// failure in one test group does not block the cleanup of the other test groups. It only logs its error, because the
// caller returns the error of the pass.
func (r *Reconciler) cleanupAfterReconcileFailure(ctx context.Context, validationRequestName string) {
	if err := r.cleanupPersistedTestGroupObjects(ctx, validationRequestName); err != nil {
		klog.FromContext(ctx).Error(err, "Failed to clean up finished TestGroup objects")
	}
}

// persistAndCleanup writes the status, and then deletes the test resources of the finished attempts. It deletes
// nothing when the status write fails.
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

// transitionValidationRequestToRunning starts the test groups of the request, and writes the phase Running.
func (r *Reconciler) transitionValidationRequestToRunning(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, deletedNodes []string, skippedTests []string) (ctrl.Result, error) {
	validationRequest.Status.Phase = v1alpha1.ValidationPhaseRunning
	validationRequest.Status.Skipped = buildSkippedStatus(validationRequest.Status.Skipped, deletedNodes, skippedTests)

	// The claim comes before the test resources, as the lifecycle-manager sets its annotation first.
	r.claim(validationRequest)

	if err := r.startPendingTestGroups(ctx, validationRequest); err != nil {
		return ctrl.Result{}, err
	}

	// When this write fails, the next pass finds the test resources by their fixed names, adopts them, and writes the
	// status again.
	if err := r.Status().Update(ctx, validationRequest); err != nil {
		return ctrl.Result{}, fmt.Errorf("update ValidationRequest %q status to running: %w",
			validationRequest.Name, err)
	}

	return ctrl.Result{}, nil
}

// nodeHolder returns the name of another request that runs on one of nodes, or "" when the nodes are free. It reads
// the requests from the cache. The claims cover a request that a pass started, and that the cache does not show as
// Running yet.
func (r *Reconciler) nodeHolder(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	nodes map[string]bool) (string, error) {
	for _, node := range slices.Sorted(maps.Keys(nodes)) {
		list := &v1alpha1.ValidationRequestList{}
		if err := r.List(ctx, list, client.MatchingFields{stage.ValidationRequestNodeField: node}); err != nil {
			return "", fmt.Errorf("list the ValidationRequests of node %q: %w", node, err)
		}

		claimed := r.claimOf(node)

		for _, other := range list.Items {
			if other.UID == validationRequest.UID || other.DeletionTimestamp != nil {
				continue
			}

			if holdsNode(&other, claimed) {
				return other.Name, nil
			}
		}
	}

	return "", nil
}

// holdsNode reports whether the request other holds a node. claimed is the UID of the request that the controller
// started last on the node. A request that the cache does not show as Running holds the node only through that claim.
func holdsNode(other *v1alpha1.ValidationRequest, claimed types.UID) bool {
	switch other.Status.Phase {
	case v1alpha1.ValidationPhaseRunning:
		return true
	case v1alpha1.ValidationPhaseSucceeded, v1alpha1.ValidationPhaseFailed:
		return false
	case v1alpha1.ValidationPhasePending:
		fallthrough
	default:
		// The phase of a new request is empty.
		return other.UID == claimed
	}
}

// claim records that the request runs on its nodes.
func (r *Reconciler) claim(validationRequest *v1alpha1.ValidationRequest) {
	r.claimsMu.Lock()
	defer r.claimsMu.Unlock()

	for _, node := range validationRequest.TargetNodeNames() {
		r.claims[node] = validationRequest.UID
	}
}

// claimOf returns the UID of the request that the controller started last on node.
func (r *Reconciler) claimOf(node string) types.UID {
	r.claimsMu.Lock()
	defer r.claimsMu.Unlock()

	return r.claims[node]
}

// reconcileTestGroups updates the running test groups, and reports which phases the test groups have then.
func (r *Reconciler) reconcileTestGroups(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (hasFailed, hasRunning, hasPending bool, err error) {
	for i := range validationRequest.Status.TestGroups {
		currentTestGroup := &validationRequest.Status.TestGroups[i]
		// The update can change the phase, so it comes before the count.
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

// reconcileRunningTestGroup ends the running attempt of a test group when its node is gone, its test resource
// finished, or its test timed out. A failed attempt sends the test group back to Pending while the test has retries,
// and fails the test group after the last retry.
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
	timedOut := attemptTimedOut(testGroupAttempt, timeout)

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

	// The order of the checks matters:
	//  1. A deleted node comes first. Its attempt fails with NodeDeleted, never BatchMinimumNotMet. It is the only
	//     failed attempt that can succeed the test group: the BatchFailurePolicy Ignore skips the test.
	//  2. Success comes before the timeout. A late pass can see the timeout of an attempt that passed in time.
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

// attemptTimedOut reports whether attempt has run for timeout or longer. A timeout of 0 means no limit.
func attemptTimedOut(attempt *v1alpha1.AttemptStatus, timeout time.Duration) bool {
	return timeout > 0 && time.Since(attempt.StartTime.Time) >= timeout
}

// checkAttemptObjectStatus reads the status of the test resource of an attempt. A test resource that does not exist
// reads as a failure. A finished attempt whose test resource the controller deleted looks the same. So it reports a
// failure only when the request is current.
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
// its test: the report of a passed attempt, or of the last failed attempt. A test group that succeeds because the
// request skipped its test records no result.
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

// checkValidationRequestIsCurrent reads the request from the API server, and returns an error when the cached request
// is stale. A stale request can fail an attempt that passed, and create a test resource for a retry that no status
// records.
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

// cleanupPersistedTestGroupObjects reads the request again, and deletes the test resources of its finished attempts.
// The read gives only the results that a status write stored.
func (r *Reconciler) cleanupPersistedTestGroupObjects(ctx context.Context, name string) error {
	var persisted v1alpha1.ValidationRequest
	if err := r.Get(ctx, client.ObjectKey{Name: name}, &persisted); err != nil {
		return client.IgnoreNotFound(fmt.Errorf("get ValidationRequest %q: %w", name, err))
	}

	return r.cleanupFinishedTestGroupObjects(ctx, &persisted)
}

// cleanupFinishedTestGroupObjects deletes the test resources of the finished attempts. Call it only after the status
// write: until then, a pass after a status conflict reads the result from the test resource.
func (r *Reconciler) cleanupFinishedTestGroupObjects(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	for i := range validationRequest.Status.TestGroups {
		group := &validationRequest.Status.TestGroups[i]

		objectName, finished := finishedAttemptObject(group)
		if !finished {
			continue
		}

		// The controller has no kind for a test that it cannot run. The garbage collector deletes such a test
		// resource with the request.
		testCfg, unsupported := r.testOf(group)
		if testCfg == nil || unsupported != "" {
			continue
		}

		deleted, err := r.checkTestGroupObjectDeleted(ctx, testCfg, objectName)
		if err != nil {
			return err
		}

		if !deleted {
			if err := r.deleteTestGroupObject(ctx, testCfg, objectName); err != nil {
				return err
			}
		}
	}

	return nil
}

// finishedAttemptObject returns the name of the test resource of the last attempt of group. It reports false when
// that attempt has no test resource, or has not finished.
func finishedAttemptObject(group *v1alpha1.TestGroupStatus) (string, bool) {
	if len(group.Attempts) == 0 {
		return "", false
	}

	attempt := group.Attempts[len(group.Attempts)-1]
	if attempt.ObjectName == "" ||
		(attempt.Phase != v1alpha1.ValidationPhaseSucceeded && attempt.Phase != v1alpha1.ValidationPhaseFailed) {
		return "", false
	}

	return attempt.ObjectName, true
}

// startPendingTestGroups starts an attempt of each pending test group whose node is free.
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

// startPendingTestGroup starts an attempt of a pending test group, and reports whether it started one.
// runningTestGroupNodes holds the nodes of the running test groups. The nodes of the test group join it when the
// attempt starts, or when the test resource of the previous attempt still exists.
func (r *Reconciler) startPendingTestGroup(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, currentPendingTestGroup *v1alpha1.TestGroupStatus,
	runningTestGroupNodes map[string]bool) (bool, error) {
	if anyNodeIn(currentPendingTestGroup.Nodes, runningTestGroupNodes) {
		return false, nil
	}

	isBlocked, blockedByPendingDeletion, err := r.checkPendingTestGroupBlocked(ctx, validationRequest,
		currentPendingTestGroup)
	if err != nil {
		return false, err
	}

	if isBlocked {
		if blockedByPendingDeletion {
			addNodes(runningTestGroupNodes, currentPendingTestGroup.Nodes)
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

	addNodes(runningTestGroupNodes, currentPendingTestGroup.Nodes)

	return true, nil
}

// anyNodeIn reports whether one of nodes is in set.
func anyNodeIn(nodes []string, set map[string]bool) bool {
	for _, n := range nodes {
		if set[n] {
			return true
		}
	}

	return false
}

// addNodes adds nodes to set.
func addNodes(set map[string]bool, nodes []string) {
	for _, n := range nodes {
		set[n] = true
	}
}

// checkPendingTestGroupBlocked reports whether a pending test group cannot start. A deleted node can end the test
// group before it starts. The test resource of the previous attempt blocks the test group until the garbage collector
// deletes it, for example after a foreground deletion. blockedByPendingDeletion is true then: the test group holds its
// node as a running test group does.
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

// testGroupTimeoutRemaining returns the time until the timeout of the running attempt of g. It returns 0 when g does
// not run, or when its test has no timeout. A timeout that passed gives one second, so that a pass ends the attempt.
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

// nodeExists reports whether the node exists. It reads the cache first. The cache can lag a new node, so it reads the
// API server when the cache does not have the node.
func (r *Reconciler) nodeExists(ctx context.Context, name string) (bool, error) {
	return kubeclient.GetCachedOrLive(ctx, r.Client, r.APIReader, client.ObjectKey{Name: name}, &corev1.Node{})
}
