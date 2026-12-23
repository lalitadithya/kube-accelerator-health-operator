package validation

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// decide is step 2: it decides the status of a copy of validationRequest, and plans the actions of step 4.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.Reconcile
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileInit
func (r *Reconciler) decide(ctx context.Context, validationRequest *v1alpha1.ValidationRequest) (decision, error) {
	decided := decision{request: validationRequest.DeepCopy()}

	var err error

	switch validationRequest.Status.Phase {
	case "":
		now := metav1.Now()
		decided.request.Status.Phase = v1alpha1.ValidationPhasePending
		decided.request.Status.StartTime = &now

		klog.FromContext(ctx).Info("ValidationRequest started", "trigger", validationRequest.Spec.Trigger,
			"targets", validationRequest.Spec.Targets, "tests", validationRequest.Spec.Tests)

		err = r.reconcilePending(ctx, decided.request)
	case v1alpha1.ValidationPhasePending:
		err = r.reconcilePending(ctx, decided.request)
	case v1alpha1.ValidationPhaseRunning:
		if decided.err = r.reconcileRunning(ctx, decided.request); decided.err != nil {
			decided.request = validationRequest
		}
	case v1alpha1.ValidationPhaseSucceeded, v1alpha1.ValidationPhaseFailed:
	}

	if err != nil {
		return decision{}, fmt.Errorf("failed to build the test groups: %w", err)
	}

	if !equality.Semantic.DeepEqual(decided.request.Status, validationRequest.Status) {
		return decided, nil
	}

	if err := r.planActions(ctx, &decided); err != nil {
		return decision{}, fmt.Errorf("failed to plan the actions: %w", err)
	}

	return decided, nil
}

// planActions plans the actions of step 4 on the recorded status: the deletions first, and then the starts.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunning
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupAfterReconcileFailure
func (r *Reconciler) planActions(ctx context.Context, d *decision) error {
	validationRequest := d.request

	cleanup, err := r.finishedObjects(ctx, validationRequest)
	d.cleanup = cleanup

	if d.err != nil {
		if err != nil {
			klog.FromContext(ctx).Error(err, "Failed to clean up finished TestGroup objects")
		}

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to find the finished test resources: %w", err)
	}

	failed := slices.ContainsFunc(validationRequest.Status.TestGroups, func(g v1alpha1.TestGroupStatus) bool {
		return g.Phase == v1alpha1.ValidationPhaseFailed
	})
	if validationRequest.Status.Phase != v1alpha1.ValidationPhaseRunning || failed {
		return nil
	}

	if err := r.planStarts(ctx, d); err != nil {
		return fmt.Errorf("failed to plan the new attempts: %w", err)
	}

	return nil
}

// reconcilePending builds the test groups of a pending request whose nodes are ready, or ends a request with no test.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcilePending
func (r *Reconciler) reconcilePending(ctx context.Context, validationRequest *v1alpha1.ValidationRequest) error {
	existingNodes, deletedNodes, allReady, err := r.classifyPendingNodes(ctx, validationRequest)
	if err != nil {
		return fmt.Errorf("failed to read the target nodes: %w", err)
	}

	if !allReady {
		return nil
	}

	if len(existingNodes) == 0 && len(nodeGroupTargets(validationRequest)) == 0 {
		r.completeValidationRequest(ctx, validationRequest, v1alpha1.ValidationPhaseSucceeded, deletedNodes, nil)

		return nil
	}

	testGroups, failedGroupsPresent, skippedTests := buildInitialTestGroups(validationRequest, r.Tests, existingNodes)

	if len(skippedTests) > 0 {
		klog.FromContext(ctx).Info("Skipping tests: batch minimum not met and BatchFailurePolicy is ignore",
			"tests", skippedTests)
	}

	if len(testGroups) == 0 {
		r.completeValidationRequest(ctx, validationRequest, v1alpha1.ValidationPhaseSucceeded, deletedNodes,
			skippedTests)

		return nil
	}

	validationRequest.Status.TestGroups = testGroups

	if failedGroupsPresent {
		r.completeValidationRequest(ctx, validationRequest, v1alpha1.ValidationPhaseFailed, deletedNodes,
			skippedTests)

		return nil
	}

	r.transitionValidationRequestToRunning(validationRequest, deletedNodes, skippedTests)

	return nil
}

// reconcileRunning updates the running test groups, and ends a done request with no interrupted test resource left.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunning
func (r *Reconciler) reconcileRunning(ctx context.Context, validationRequest *v1alpha1.ValidationRequest) error {
	hasFailedTestGroups, hasRunningTestGroups, hasPendingTestGroups, err := r.reconcileTestGroups(ctx, validationRequest)
	if err != nil {
		return fmt.Errorf("failed to update the running test groups: %w", err)
	}

	if hasRunningTestGroups || (hasPendingTestGroups && !hasFailedTestGroups) {
		return nil
	}

	remaining, err := r.interruptedObjectsRemain(ctx, validationRequest)
	if err != nil {
		return fmt.Errorf("failed to find the test resources of the interrupted attempts: %w", err)
	}

	if remaining {
		klog.FromContext(ctx).V(2).Info("ValidationRequest waits until the test resources of its interrupted " +
			"attempts are gone")

		return nil
	}

	r.completeValidationRequest(ctx, validationRequest, terminalPhase(hasFailedTestGroups, validationRequest), nil,
		nil)

	return nil
}

// interruptedObjectsRemain reports whether the test resource of an interrupted last attempt of a group still exists.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupFinishedTestGroupObjects
func (r *Reconciler) interruptedObjectsRemain(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (bool, error) {
	for i := range validationRequest.Status.TestGroups {
		attempt, finished := finishedAttempt(&validationRequest.Status.TestGroups[i])
		if !finished || !interrupted(attempt.FailureReason) {
			continue
		}

		remains, err := r.testObjectRemains(ctx, validationRequest, attempt)
		if err != nil {
			return false, fmt.Errorf("failed to check the test resource %s: %w", attempt.ObjectName, err)
		}

		if remains {
			return true, nil
		}
	}

	return false, nil
}

// interrupted reports whether the controller ended an attempt whose test resource can still run.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: providerInterrupted
func interrupted(reason v1alpha1.ValidationFailureReason) bool {
	return reason == v1alpha1.ValidationFailureTestTimeout || reason == v1alpha1.ValidationFailureNodeReadinessViolation ||
		reason == v1alpha1.ValidationFailureNodeDeleted
}

// completeValidationRequest decides the terminal phase, with the skipped nodes and tests and the completion time.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.completeValidationRequest
func (r *Reconciler) completeValidationRequest(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, phase v1alpha1.ValidationPhase,
	skippedNodes, skippedTests []string) {
	validationRequest.Status.Skipped = buildSkippedStatus(validationRequest.Status.Skipped, skippedNodes, skippedTests)

	now := metav1.Now()
	validationRequest.Status.Phase = phase
	validationRequest.Status.CompletionTime = &now

	var skippedNodeNames, skippedTestNames []string
	if validationRequest.Status.Skipped != nil {
		skippedNodeNames = validationRequest.Status.Skipped.Nodes
		skippedTestNames = validationRequest.Status.Skipped.Tests
	}

	klog.FromContext(ctx).Info("ValidationRequest completed", "phase", phase, "skippedNodes", skippedNodeNames,
		"skippedTests", skippedTestNames, "results", len(validationRequest.Status.Results))
}

// transitionValidationRequestToRunning decides the phase Running of the request, and claims its nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.transitionValidationRequestToRunning
func (r *Reconciler) transitionValidationRequestToRunning(validationRequest *v1alpha1.ValidationRequest,
	deletedNodes []string, skippedTests []string) {
	validationRequest.Status.Phase = v1alpha1.ValidationPhaseRunning
	validationRequest.Status.Skipped = buildSkippedStatus(validationRequest.Status.Skipped, deletedNodes, skippedTests)

	r.claim(validationRequest)
}

// reconcileTestGroups updates the running test groups, and reports which phases the test groups have then.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileTestGroups
func (r *Reconciler) reconcileTestGroups(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (hasFailed, hasRunning, hasPending bool, err error) {
	for i := range validationRequest.Status.TestGroups {
		currentTestGroup := &validationRequest.Status.TestGroups[i]
		if currentTestGroup.Phase == v1alpha1.ValidationPhaseRunning {
			if err := r.reconcileRunningTestGroup(ctx, validationRequest, currentTestGroup); err != nil {
				return false, false, false, fmt.Errorf("failed to update test group %s: %w", currentTestGroup.Name, err)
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

// reconcileRunningTestGroup ends the attempt of a group whose node is gone or not ready, or that ended or timed out.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunningTestGroup
func (r *Reconciler) reconcileRunningTestGroup(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, currentTestGroup *v1alpha1.TestGroupStatus) error {
	testGroupAttempt := &currentTestGroup.Attempts[len(currentTestGroup.Attempts)-1]

	testConfigForGroup, err := r.testOfAttempt(currentTestGroup, testGroupAttempt)
	if err != nil {
		return fmt.Errorf("failed to find the test of the running attempt: %w", err)
	}

	timeout := testConfigForGroup.spec.Timeout.Duration
	timedOut := attemptTimedOut(testGroupAttempt, timeout)

	newTestGroupPhaseIfAttemptFailed := newTestGroupPhaseAfterAttempt(len(currentTestGroup.Attempts),
		int(testConfigForGroup.spec.Retries))

	deletedNodes, nodesFailingReadiness, err := r.fetchDeletedAndNotReadyNodes(ctx, validationRequest, currentTestGroup)
	if err != nil {
		return fmt.Errorf("failed to check the nodes of the test group: %w", err)
	}

	testGroupObjectSucceeded, testGroupObjectFailed, report, err := r.checkAttemptObjectStatus(ctx,
		validationRequest, testConfigForGroup, testGroupAttempt)
	if err != nil {
		return fmt.Errorf("failed to check the attempt: %w", err)
	}

	var failedNodes []string

	var newGroupPhase, attemptPhase v1alpha1.ValidationPhase

	var attemptFailureReason v1alpha1.ValidationFailureReason

	switch {
	case len(deletedNodes) > 0:
		failedNodes = deletedNodes
		newGroupPhase = removeDeletedNodesFromTestGroup(ctx, validationRequest, currentTestGroup, deletedNodes, r.Tests)
		attemptPhase = v1alpha1.ValidationPhaseFailed
		attemptFailureReason = v1alpha1.ValidationFailureNodeDeleted
		report = testReport{outcome: v1alpha1.ValidationOutcomeUnknown,
			message: "nodes of the run were deleted: " + strings.Join(deletedNodes, ", ")}
	case len(nodesFailingReadiness) > 0:
		failedNodes = nodesFailingReadiness
		newGroupPhase = newTestGroupPhaseIfAttemptFailed
		attemptPhase = v1alpha1.ValidationPhaseFailed
		attemptFailureReason = v1alpha1.ValidationFailureNodeReadinessViolation
		report = testReport{outcome: v1alpha1.ValidationOutcomeUnknown,
			message: "nodes of the run no longer met the readiness criteria: " + strings.Join(nodesFailingReadiness, ", ")}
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

	finalizeTestGroupAttempt(ctx, validationRequest, currentTestGroup, newGroupPhase, attemptPhase,
		attemptFailureReason, failedNodes, report)

	return nil
}

// testOfAttempt returns the test of the running attempt of group, or an error that holds the nodes for a changed test.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_identity.go: ValidationRequestReconciler.trustedProviderKinds
func (r *Reconciler) testOfAttempt(group *v1alpha1.TestGroupStatus, attempt *v1alpha1.AttemptStatus) (*test, error) {
	testCfg, unsupported := r.testOf(group)

	switch {
	case unsupported != "":
		return nil, fmt.Errorf("the controller cannot run the test of attempt %s now, %s: restore the test, or delete "+
			"the request", attempt.ObjectName, unsupported)
	case attemptGVK(attempt) != testCfg.gvk:
		return nil, fmt.Errorf("attempt %s has the kind %s, and the ValidationTest %s now has the kind %s: restore the "+
			"test, or delete the request", attempt.ObjectName, attemptGVK(attempt), testCfg.name, testCfg.gvk)
	}

	return testCfg, nil
}

// attemptTimedOut reports whether attempt has run for timeout or longer.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunningTestGroup
func attemptTimedOut(attempt *v1alpha1.AttemptStatus, timeout time.Duration) bool {
	return time.Since(attempt.StartTime.Time) >= timeout
}

// checkAttemptObjectStatus reads the test resource of an attempt, and reports a failure only for a current request.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.checkAttemptObjectStatus
func (r *Reconciler) checkAttemptObjectStatus(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, testCfg *test,
	attempt *v1alpha1.AttemptStatus) (bool, bool, testReport, error) {
	succeeded, failed, report, err := r.checkTestGroupObjectStatus(ctx, testCfg, attempt)
	if err != nil {
		return false, false, testReport{}, fmt.Errorf("failed to read the test resource %s: %w", attempt.ObjectName,
			err)
	}

	if failed {
		if err := r.checkValidationRequestIsCurrent(ctx, validationRequest); err != nil {
			return false, false, testReport{}, fmt.Errorf("failed to check that the request is current: %w", err)
		}
	}

	return succeeded, failed, report, nil
}

// finalizeTestGroupAttempt ends the last attempt, and records the result of a passed attempt or of a failed test group.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.finalizeTestGroupAttempt
func finalizeTestGroupAttempt(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	currentTestGroup *v1alpha1.TestGroupStatus, newGroupPhase, attemptPhase v1alpha1.ValidationPhase,
	attemptFailureReason v1alpha1.ValidationFailureReason, failedNodes []string, report testReport) {
	testGroupAttempt := &currentTestGroup.Attempts[len(currentTestGroup.Attempts)-1]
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
}

// checkValidationRequestIsCurrent returns an error when the API server has a newer version of the cached request.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.checkValidationRequestIsCurrent
func (r *Reconciler) checkValidationRequestIsCurrent(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	var live v1alpha1.ValidationRequest
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(validationRequest), &live); err != nil {
		return fmt.Errorf("failed to read the ValidationRequest from the API server: %w", err)
	}

	if live.ResourceVersion != validationRequest.ResourceVersion {
		return fmt.Errorf("ValidationRequest %q is stale: read resourceVersion %s, current is %s",
			validationRequest.Name, validationRequest.ResourceVersion, live.ResourceVersion)
	}

	return nil
}

// terminalPhase returns Failed when a test group failed, unless the request skipped all of its nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: terminalPhase
func terminalPhase(hasFailedTestGroups bool, validationRequest *v1alpha1.ValidationRequest) v1alpha1.ValidationPhase {
	if hasFailedTestGroups && !allNodesSkipped(validationRequest) {
		return v1alpha1.ValidationPhaseFailed
	}

	return v1alpha1.ValidationPhaseSucceeded
}

// testOf returns the test of the one-test group, and why the controller cannot run it, always for a nil test.
func (r *Reconciler) testOf(group *v1alpha1.TestGroupStatus) (*test, string) {
	if len(group.Tests) == 0 {
		return nil, fmt.Sprintf("test group %s has no test", group.Name)
	}

	return r.Tests.get(group.Tests[0])
}

// finishedObjects returns the cached test resources of the finished attempts, and on an error those that it found.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupFinishedTestGroupObjects
func (r *Reconciler) finishedObjects(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) ([]*unstructured.Unstructured, error) {
	var objects []*unstructured.Unstructured

	for i := range validationRequest.Status.TestGroups {
		attempt, finished := finishedAttempt(&validationRequest.Status.TestGroups[i])
		if !finished {
			continue
		}

		object, err := r.ownedTestObject(ctx, validationRequest, attempt)
		if err != nil {
			return objects, fmt.Errorf("failed to read the test resource %s: %w", attempt.ObjectName, err)
		}

		if object != nil {
			objects = append(objects, object)
		}
	}

	return objects, nil
}

// finishedAttempt returns the last attempt of group, when that attempt ended and has a test resource.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupFinishedTestGroupObjects
func finishedAttempt(group *v1alpha1.TestGroupStatus) (*v1alpha1.AttemptStatus, bool) {
	attempt, found := lastAttempt(group)
	if !found ||
		(attempt.Phase != v1alpha1.ValidationPhaseSucceeded && attempt.Phase != v1alpha1.ValidationPhaseFailed) {
		return nil, false
	}

	return attempt, true
}

// planStarts plans an attempt of each pending test group whose nodes are free, after it reserves the occupied nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroups
func (r *Reconciler) planStarts(ctx context.Context, d *decision) error {
	validationRequest := d.request

	runningTestGroupNodes, err := r.occupiedNodes(ctx, validationRequest)
	if err != nil {
		return fmt.Errorf("failed to find the occupied nodes: %w", err)
	}

	var pendingTestGroups []int

	for i, currentTestGroup := range validationRequest.Status.TestGroups {
		if currentTestGroup.Phase == v1alpha1.ValidationPhasePending {
			pendingTestGroups = append(pendingTestGroups, i)
		}
	}

	for _, pendingGroupIndex := range pendingTestGroups {
		group := &validationRequest.Status.TestGroups[pendingGroupIndex]

		starts, err := r.planStart(ctx, validationRequest, group, runningTestGroupNodes)
		if err != nil {
			return fmt.Errorf("failed to plan the start of test group %s: %w", group.Name, err)
		}

		if starts {
			d.starts = append(d.starts, pendingGroupIndex)
		}
	}

	return nil
}

// planStart reports whether a pending test group starts its next attempt: its nodes are free and its test can run.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroup
func (r *Reconciler) planStart(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	currentPendingTestGroup *v1alpha1.TestGroupStatus, runningTestGroupNodes map[string]bool) (bool, error) {
	if slices.ContainsFunc(currentPendingTestGroup.Nodes, func(n string) bool { return runningTestGroupNodes[n] }) {
		return false, nil
	}

	isBlocked, err := r.checkPendingTestGroupBlocked(ctx, validationRequest, currentPendingTestGroup)
	if err != nil {
		return false, fmt.Errorf("failed to check whether the test group can start: %w", err)
	}

	if isBlocked {
		return false, nil
	}

	testCfg, unsupported := r.testOf(currentPendingTestGroup)
	if testCfg == nil || unsupported != "" {
		currentPendingTestGroup.Phase = v1alpha1.ValidationPhaseFailed
		recordResults(validationRequest, currentPendingTestGroup,
			testReport{outcome: v1alpha1.ValidationOutcomeUnknown, message: unsupported})

		return false, nil
	}

	if r.failUncachedReadiness(ctx, validationRequest, currentPendingTestGroup) {
		return false, nil
	}

	for _, n := range currentPendingTestGroup.Nodes {
		runningTestGroupNodes[n] = true
	}

	return true, nil
}

// occupiedNodes returns the nodes of the running test groups and of the groups whose old test resource still exists.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.occupiedNodes
func (r *Reconciler) occupiedNodes(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (map[string]bool, error) {
	nodes := make(map[string]bool)

	for i := range validationRequest.Status.TestGroups {
		group := &validationRequest.Status.TestGroups[i]
		if group.Phase != v1alpha1.ValidationPhaseRunning {
			held, err := r.awaitingTestObjectDeletion(ctx, validationRequest, group)
			if err != nil {
				return nil, fmt.Errorf("failed to check the last attempt of test group %s: %w", group.Name, err)
			}

			if !held {
				continue
			}
		}

		for _, node := range group.Nodes {
			nodes[node] = true
		}
	}

	return nodes, nil
}

// awaitingTestObjectDeletion reports whether the old test resource of a retry or an interrupted attempt still exists.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.awaitingProviderDeletion
func (r *Reconciler) awaitingTestObjectDeletion(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	group *v1alpha1.TestGroupStatus) (bool, error) {
	previous, found := lastAttempt(group)
	if !found || (group.Phase != v1alpha1.ValidationPhasePending && !interrupted(previous.FailureReason)) {
		return false, nil
	}

	return r.testObjectRemains(ctx, validationRequest, previous)
}

// checkPendingTestGroupBlocked reports whether a pending test group cannot start: a node is deleted or is not ready.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.checkPendingTestGroupBlocked
func (r *Reconciler) checkPendingTestGroupBlocked(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, currentPendingTestGroup *v1alpha1.TestGroupStatus) (bool, error) {
	deletedNodes, nodesFailingReadiness, err := r.fetchDeletedAndNotReadyNodes(ctx, validationRequest,
		currentPendingTestGroup)
	if err != nil {
		return false, fmt.Errorf("failed to check the nodes of the test group: %w", err)
	}

	if len(deletedNodes) > 0 {
		nextPhase := removeDeletedNodesFromTestGroup(ctx, validationRequest, currentPendingTestGroup, deletedNodes,
			r.Tests)
		if nextPhase == v1alpha1.ValidationPhaseFailed {
			recordResults(validationRequest, currentPendingTestGroup, testReport{
				outcome: v1alpha1.ValidationOutcomeUnknown,
				message: "nodes of the run were deleted: " + strings.Join(deletedNodes, ", "),
			})
		}

		if nextPhase != v1alpha1.ValidationPhasePending {
			return true, nil
		}
	}

	return len(nodesFailingReadiness) > 0, nil
}
