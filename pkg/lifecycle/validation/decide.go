package validation

import (
	"context"
	"fmt"
	"strings"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// decide is step 2: it decides the status of a copy of validationRequest, and plans the actions of step 4.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.Reconcile
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileInit
func (r *Reconciler) decide(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) (decision, error) {
	decided := decision{request: validationRequest.DeepCopy()}

	var err error

	switch validationRequest.Status.Phase {
	case "":
		now := metav1.Now()
		decided.request.Status.Phase = incidentv1alpha1.ValidationPhasePending
		decided.request.Status.StartTime = &now

		logger := klog.FromContext(ctx)
		logger.Info("ValidationRequest started",
			"trigger", validationRequest.Spec.Trigger,
			"targets", validationRequest.Spec.Targets,
			"tests", validationRequest.Spec.Tests)

		return decided, nil
	case incidentv1alpha1.ValidationPhasePending:
		err = r.reconcilePending(ctx, decided.request)
	case incidentv1alpha1.ValidationPhaseRunning:
		if decided.err = r.reconcileRunning(ctx, decided.request); decided.err != nil {
			decided.request = validationRequest
		}
	case incidentv1alpha1.ValidationPhaseSucceeded, incidentv1alpha1.ValidationPhaseFailed:
	}

	if err != nil {
		return decision{}, fmt.Errorf("failed to build the test groups: %w", err)
	}

	if !apiequality.Semantic.DeepEqual(decided.request.Status, validationRequest.Status) {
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
func (r *Reconciler) planActions(ctx context.Context, decision *decision) error {
	validationRequest := decision.request

	if r.cleanedUp(validationRequest) {
		return nil
	}

	cleanup, err := r.finishedObjects(ctx, validationRequest)
	decision.cleanup = cleanup

	if decision.err != nil {
		if err != nil {
			klog.FromContext(ctx).Error(err, "Failed to clean up finished TestGroup objects")
		}

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to find the finished test objects: %w", err)
	}

	r.recordCleaned(validationRequest, cleanup)

	isRunning := validationRequest.Status.Phase == incidentv1alpha1.ValidationPhaseRunning
	if !isRunning || anyTestGroupFailed(validationRequest) {
		return nil
	}

	if err := r.planStarts(ctx, decision); err != nil {
		return fmt.Errorf("failed to plan the new attempts: %w", err)
	}

	return nil
}

// cleanedUp reports whether the ended request has no test object left, as an earlier pass found.
func (r *Reconciler) cleanedUp(validationRequest *incidentv1alpha1.ValidationRequest) bool {
	r.cleanedMu.Lock()
	defer r.cleanedMu.Unlock()

	return r.cleaned[validationRequest.Name] == validationRequest.UID
}

// recordCleaned records an ended request whose cleanup found no test object, so that its passes read none again.
func (r *Reconciler) recordCleaned(
	validationRequest *incidentv1alpha1.ValidationRequest,
	cleanup []*unstructured.Unstructured,
) {
	ended := validationRequest.Status.Phase == incidentv1alpha1.ValidationPhaseSucceeded ||
		validationRequest.Status.Phase == incidentv1alpha1.ValidationPhaseFailed
	if !ended || len(cleanup) > 0 {
		return
	}

	r.cleanedMu.Lock()
	defer r.cleanedMu.Unlock()

	r.cleaned[validationRequest.Name] = validationRequest.UID
}

// anyTestGroupFailed reports whether a test group of the request failed.
func anyTestGroupFailed(validationRequest *incidentv1alpha1.ValidationRequest) bool {
	for _, group := range validationRequest.Status.TestGroups {
		if group.Phase == incidentv1alpha1.ValidationPhaseFailed {
			return true
		}
	}

	return false
}

// reconcilePending builds the test groups of a pending request whose nodes are ready, or ends a request with no test.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcilePending
func (r *Reconciler) reconcilePending(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) error {
	existingNodes, deletedNodes, allReady, err := r.classifyPendingNodes(ctx, validationRequest)
	if err != nil {
		return fmt.Errorf("failed to read the target nodes: %w", err)
	}

	if !allReady {
		return nil
	}

	if len(existingNodes) == 0 && len(nodeGroupTargets(validationRequest)) == 0 {
		r.completeValidationRequest(ctx, validationRequest, incidentv1alpha1.ValidationPhaseSucceeded, deletedNodes, nil)

		return nil
	}

	testGroups, failedGroupsPresent, skippedTests := buildInitialTestGroups(
		validationRequest,
		r.Tests,
		existingNodes,
		r.uncachedReadiness(ctx, validationRequest),
	)

	if len(skippedTests) > 0 {
		logger := klog.FromContext(ctx)
		logger.Info("Skipping tests: batch minimum not met and BatchFailurePolicy is ignore", "tests", skippedTests)
	}

	if len(testGroups) == 0 {
		r.completeValidationRequest(
			ctx,
			validationRequest,
			incidentv1alpha1.ValidationPhaseSucceeded,
			deletedNodes,
			skippedTests,
		)

		return nil
	}

	validationRequest.Status.TestGroups = testGroups

	if failedGroupsPresent {
		r.completeValidationRequest(
			ctx,
			validationRequest,
			incidentv1alpha1.ValidationPhaseFailed,
			deletedNodes,
			skippedTests,
		)

		return nil
	}

	r.transitionValidationRequestToRunning(validationRequest, deletedNodes, skippedTests)

	return nil
}

// reconcileRunning updates the running test groups, and ends a done request with no interrupted test object left.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunning
func (r *Reconciler) reconcileRunning(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) error {
	hasFailedTestGroups, hasRunningTestGroups, hasPendingTestGroups, err := r.reconcileTestGroups(ctx, validationRequest)
	if err != nil {
		return fmt.Errorf("failed to update the running test groups: %w", err)
	}

	pendingGroupsCanStart := hasPendingTestGroups && !hasFailedTestGroups
	if hasRunningTestGroups || pendingGroupsCanStart {
		return nil
	}

	remaining, err := r.interruptedObjectsRemain(ctx, validationRequest)
	if err != nil {
		return fmt.Errorf("failed to find the test objects of the interrupted attempts: %w", err)
	}

	if remaining {
		logger := klog.FromContext(ctx)
		logger.V(2).Info("ValidationRequest waits until the test objects of its interrupted attempts are gone")

		return nil
	}

	phase := terminalPhase(hasFailedTestGroups, validationRequest)
	r.completeValidationRequest(ctx, validationRequest, phase, nil, nil)

	return nil
}

// interruptedObjectsRemain reports whether the test object of an interrupted last attempt of a group still exists.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupFinishedTestGroupObjects
func (r *Reconciler) interruptedObjectsRemain(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) (bool, error) {
	for i := range validationRequest.Status.TestGroups {
		attempt, finished := finishedAttempt(&validationRequest.Status.TestGroups[i])
		if !finished || !interrupted(attempt.FailureReason) {
			continue
		}

		remains, err := r.testObjectRemains(ctx, validationRequest, attempt)
		if err != nil {
			return false, fmt.Errorf("failed to check the test object %s: %w", attempt.ObjectName, err)
		}

		if remains {
			return true, nil
		}
	}

	return false, nil
}

// interrupted reports whether the controller ended an attempt whose test object can still run.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: providerInterrupted
func interrupted(reason incidentv1alpha1.ValidationFailureReason) bool {
	return reason == incidentv1alpha1.ValidationFailureTestTimeout ||
		reason == incidentv1alpha1.ValidationFailureNodeReadinessViolation ||
		reason == incidentv1alpha1.ValidationFailureNodeDeleted
}

// completeValidationRequest decides the terminal phase, with the skipped nodes and tests and the completion time.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.completeValidationRequest
func (r *Reconciler) completeValidationRequest(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	phase incidentv1alpha1.ValidationPhase,
	skippedNodes []string,
	skippedTests []string,
) {
	validationRequest.Status.Skipped = buildSkippedStatus(validationRequest.Status.Skipped, skippedNodes, skippedTests)

	now := metav1.Now()
	validationRequest.Status.Phase = phase
	validationRequest.Status.CompletionTime = &now

	r.release(validationRequest)

	var skippedNodeNames, skippedTestNames []string
	if validationRequest.Status.Skipped != nil {
		skippedNodeNames = validationRequest.Status.Skipped.Nodes
		skippedTestNames = validationRequest.Status.Skipped.Tests
	}

	logger := klog.FromContext(ctx)
	logger.Info("ValidationRequest completed",
		"phase", phase,
		"skippedNodes", skippedNodeNames,
		"skippedTests", skippedTestNames,
		"results", len(validationRequest.Status.Results))
}

// transitionValidationRequestToRunning decides the phase Running of the request, and claims its nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.transitionValidationRequestToRunning
func (r *Reconciler) transitionValidationRequestToRunning(
	validationRequest *incidentv1alpha1.ValidationRequest,
	deletedNodes []string,
	skippedTests []string,
) {
	validationRequest.Status.Phase = incidentv1alpha1.ValidationPhaseRunning
	validationRequest.Status.Skipped = buildSkippedStatus(validationRequest.Status.Skipped, deletedNodes, skippedTests)

	r.claim(validationRequest)
}

// reconcileTestGroups updates the running test groups, checks once that the request is current, and reports the phases.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileTestGroups
func (r *Reconciler) reconcileTestGroups(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) (hasFailed, hasRunning, hasPending bool, err error) {
	var objectFailed bool

	states := map[string]nodeState{}

	for i := range validationRequest.Status.TestGroups {
		currentTestGroup := &validationRequest.Status.TestGroups[i]
		if currentTestGroup.Phase != incidentv1alpha1.ValidationPhaseRunning {
			continue
		}

		groupObjectFailed, err := r.reconcileRunningTestGroup(ctx, validationRequest, currentTestGroup, states)
		if err != nil {
			return false, false, false, fmt.Errorf("failed to update test group %s: %w", currentTestGroup.Name, err)
		}

		objectFailed = objectFailed || groupObjectFailed
	}

	if objectFailed {
		if err := r.checkValidationRequestIsCurrent(ctx, validationRequest); err != nil {
			return false, false, false, fmt.Errorf("failed to check that the request is current: %w", err)
		}
	}

	hasFailed, hasRunning, hasPending = groupPhases(validationRequest)

	return hasFailed, hasRunning, hasPending, nil
}

// groupPhases reports whether a test group of the request failed, whether one runs, and whether one waits.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileTestGroups
func groupPhases(validationRequest *incidentv1alpha1.ValidationRequest) (hasFailed, hasRunning, hasPending bool) {
	for _, group := range validationRequest.Status.TestGroups {
		switch group.Phase {
		case incidentv1alpha1.ValidationPhaseFailed:
			hasFailed = true
		case incidentv1alpha1.ValidationPhaseRunning:
			hasRunning = true
		case incidentv1alpha1.ValidationPhasePending:
			hasPending = true
		case incidentv1alpha1.ValidationPhaseSucceeded:
		}
	}

	return hasFailed, hasRunning, hasPending
}

// reconcileRunningTestGroup ends the attempt of a group whose node is gone or not ready, or that ended or timed out.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunningTestGroup
func (r *Reconciler) reconcileRunningTestGroup(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	currentTestGroup *incidentv1alpha1.TestGroupStatus,
	states map[string]nodeState,
) (bool, error) {
	testGroupAttempt := &currentTestGroup.Attempts[len(currentTestGroup.Attempts)-1]

	validationTestOfGroup, err := r.testOfAttempt(currentTestGroup, testGroupAttempt)
	if err != nil {
		return false, fmt.Errorf("failed to find the test of the running attempt: %w", err)
	}

	timeout := validationTestOfGroup.spec.Timeout.Duration
	timedOut := attemptTimedOut(testGroupAttempt, timeout)

	newTestGroupPhaseIfAttemptFailed := newTestGroupPhaseAfterAttempt(
		len(currentTestGroup.Attempts),
		int(validationTestOfGroup.spec.Retries),
	)

	deletedNodes, nodesFailingReadiness, err := r.fetchDeletedAndNotReadyNodes(
		ctx,
		validationRequest,
		currentTestGroup,
		states,
	)
	if err != nil {
		return false, fmt.Errorf("failed to check the nodes of the test group: %w", err)
	}

	testGroupObjectSucceeded, testGroupObjectFailed, report, err := r.checkTestGroupObjectStatus(
		ctx,
		validationTestOfGroup,
		testGroupAttempt,
	)
	if err != nil {
		return false, fmt.Errorf("failed to read the test object %s: %w", testGroupAttempt.ObjectName, err)
	}

	var (
		failedNodes          []string
		newGroupPhase        incidentv1alpha1.ValidationPhase
		attemptPhase         incidentv1alpha1.ValidationPhase
		attemptFailureReason incidentv1alpha1.ValidationFailureReason
	)

	switch {
	case len(deletedNodes) > 0:
		failedNodes = deletedNodes
		newGroupPhase = removeDeletedNodesFromTestGroup(ctx, validationRequest, currentTestGroup, deletedNodes, r.Tests)
		attemptPhase = incidentv1alpha1.ValidationPhaseFailed
		attemptFailureReason = incidentv1alpha1.ValidationFailureNodeDeleted
		report = testReport{
			outcome: incidentv1alpha1.ValidationOutcomeUnknown,
			message: "nodes of the run were deleted: " + strings.Join(deletedNodes, ", "),
		}
	case len(nodesFailingReadiness) > 0:
		failedNodes = nodesFailingReadiness
		newGroupPhase = newTestGroupPhaseIfAttemptFailed
		attemptPhase = incidentv1alpha1.ValidationPhaseFailed
		attemptFailureReason = incidentv1alpha1.ValidationFailureNodeReadinessViolation
		report = testReport{
			outcome: incidentv1alpha1.ValidationOutcomeUnknown,
			message: "nodes of the run no longer met the readiness criteria: " + strings.Join(nodesFailingReadiness, ", "),
		}
	case testGroupObjectSucceeded:
		newGroupPhase = incidentv1alpha1.ValidationPhaseSucceeded
		attemptPhase = incidentv1alpha1.ValidationPhaseSucceeded
	case timedOut:
		newGroupPhase = newTestGroupPhaseIfAttemptFailed
		attemptPhase = incidentv1alpha1.ValidationPhaseFailed
		attemptFailureReason = incidentv1alpha1.ValidationFailureTestTimeout
		report = testReport{
			outcome: incidentv1alpha1.ValidationOutcomeFailed,
			message: fmt.Sprintf("the test did not finish in %s", timeout),
		}
	case testGroupObjectFailed:
		newGroupPhase = newTestGroupPhaseIfAttemptFailed
		attemptPhase = incidentv1alpha1.ValidationPhaseFailed
		attemptFailureReason = incidentv1alpha1.ValidationFailureTestFailed
	default:
		return false, nil
	}

	finalizeTestGroupAttempt(
		ctx,
		validationRequest,
		currentTestGroup,
		newGroupPhase,
		attemptPhase,
		attemptFailureReason,
		failedNodes,
		report,
	)

	return testGroupObjectFailed, nil
}

// testOfAttempt returns the test of the running attempt of group, or an error that holds the nodes for a changed test.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_identity.go: ValidationRequestReconciler.trustedProviderKinds
func (r *Reconciler) testOfAttempt(
	group *incidentv1alpha1.TestGroupStatus,
	attempt *incidentv1alpha1.AttemptStatus,
) (*test, error) {
	validationTest, unsupported := r.testOf(group)

	switch {
	case unsupported != "":
		return nil, fmt.Errorf("cannot run the test of attempt %s: %s", attempt.ObjectName, unsupported)
	case attemptGVK(attempt) != validationTest.gvk:
		return nil, fmt.Errorf(
			"attempt %s has the kind %s, and the ValidationTest %s has the kind %s",
			attempt.ObjectName,
			attemptGVK(attempt),
			validationTest.name,
			validationTest.gvk,
		)
	}

	return validationTest, nil
}

// attemptTimedOut reports whether attempt has run for timeout or longer.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunningTestGroup
func attemptTimedOut(attempt *incidentv1alpha1.AttemptStatus, timeout time.Duration) bool {
	return time.Since(attempt.StartTime.Time) >= timeout
}

// finalizeTestGroupAttempt ends the last attempt, and records the result of a passed attempt or of a failed test group.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.finalizeTestGroupAttempt
func finalizeTestGroupAttempt(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	currentTestGroup *incidentv1alpha1.TestGroupStatus,
	newGroupPhase incidentv1alpha1.ValidationPhase,
	attemptPhase incidentv1alpha1.ValidationPhase,
	attemptFailureReason incidentv1alpha1.ValidationFailureReason,
	failedNodes []string,
	report testReport,
) {
	now := metav1.Now()

	currentTestGroup.Phase = newGroupPhase

	testGroupAttempt := &currentTestGroup.Attempts[len(currentTestGroup.Attempts)-1]
	testGroupAttempt.Phase = attemptPhase
	testGroupAttempt.FailureReason = attemptFailureReason
	testGroupAttempt.EndTime = &now
	testGroupAttempt.FailedNodes = failedNodes

	groupFailed := newGroupPhase == incidentv1alpha1.ValidationPhaseFailed
	attemptSucceeded := attemptPhase == incidentv1alpha1.ValidationPhaseSucceeded

	if groupFailed || attemptSucceeded {
		recordResults(validationRequest, currentTestGroup, report)
	}

	logger := klog.FromContext(ctx)
	logger.Info("TestGroup attempt finished",
		"testGroup", currentTestGroup.Name,
		"target", currentTestGroup.Target,
		"phase", attemptPhase,
		"failureReason", attemptFailureReason,
		"failedNodes", failedNodes,
		"outcome", report.outcome,
		"groupPhase", newGroupPhase)
}

// checkValidationRequestIsCurrent returns an error when the API server has a newer metadata of the cached request.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.checkValidationRequestIsCurrent
func (r *Reconciler) checkValidationRequestIsCurrent(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) error {
	live := &metav1.PartialObjectMetadata{}
	live.SetGroupVersionKind(incidentv1alpha1.GroupVersion.WithKind("ValidationRequest"))

	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(validationRequest), live); err != nil {
		return fmt.Errorf("failed to read the ValidationRequest from the API server: %w", err)
	}

	if live.ResourceVersion != validationRequest.ResourceVersion {
		return fmt.Errorf(
			"ValidationRequest %q is stale: read resourceVersion %s, current is %s",
			validationRequest.Name,
			validationRequest.ResourceVersion,
			live.ResourceVersion,
		)
	}

	return nil
}

// terminalPhase returns Failed when a test group failed, unless the request skipped all of its nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: terminalPhase
func terminalPhase(
	hasFailedTestGroups bool,
	validationRequest *incidentv1alpha1.ValidationRequest,
) incidentv1alpha1.ValidationPhase {
	if hasFailedTestGroups && !allNodesSkipped(validationRequest) {
		return incidentv1alpha1.ValidationPhaseFailed
	}

	return incidentv1alpha1.ValidationPhaseSucceeded
}

// testOf returns the test of the one-test group, and why the controller cannot run it, always for a nil test.
func (r *Reconciler) testOf(group *incidentv1alpha1.TestGroupStatus) (*test, string) {
	if len(group.Tests) == 0 {
		return nil, fmt.Sprintf("test group %s has no test", group.Name)
	}

	return r.Tests.get(group.Tests[0])
}

// finishedObjects returns the test objects of the finished attempts, and on an error those that it found.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupFinishedTestGroupObjects
func (r *Reconciler) finishedObjects(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) ([]*unstructured.Unstructured, error) {
	var objects []*unstructured.Unstructured

	for i := range validationRequest.Status.TestGroups {
		attempt, finished := finishedAttempt(&validationRequest.Status.TestGroups[i])
		if !finished {
			continue
		}

		object, err := r.ownedTestObject(ctx, validationRequest, attempt)
		if err != nil {
			return objects, fmt.Errorf("failed to read the test object %s: %w", attempt.ObjectName, err)
		}

		if object != nil {
			objects = append(objects, object)
		}
	}

	return objects, nil
}

// finishedAttempt returns the last attempt of group, when that attempt ended and has a test object.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupFinishedTestGroupObjects
func finishedAttempt(group *incidentv1alpha1.TestGroupStatus) (*incidentv1alpha1.AttemptStatus, bool) {
	attempt, found := lastAttempt(group)

	attemptEnded := found && (attempt.Phase == incidentv1alpha1.ValidationPhaseSucceeded ||
		attempt.Phase == incidentv1alpha1.ValidationPhaseFailed)
	if !attemptEnded {
		return nil, false
	}

	return attempt, true
}

// planStarts plans an attempt of each pending test group whose nodes are free, after it reserves the occupied nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroups
func (r *Reconciler) planStarts(ctx context.Context, decision *decision) error {
	validationRequest := decision.request

	runningTestGroupNodes, err := r.occupiedNodes(ctx, validationRequest)
	if err != nil {
		return fmt.Errorf("failed to find the occupied nodes: %w", err)
	}

	states := map[string]nodeState{}

	for i := range validationRequest.Status.TestGroups {
		group := &validationRequest.Status.TestGroups[i]
		if group.Phase != incidentv1alpha1.ValidationPhasePending {
			continue
		}

		starts, err := r.planStart(ctx, validationRequest, group, runningTestGroupNodes, states)
		if err != nil {
			return fmt.Errorf("failed to plan the start of test group %s: %w", group.Name, err)
		}

		if starts {
			decision.groupsToStart = append(decision.groupsToStart, group.Name)
		}
	}

	return nil
}

// planStart reports whether a pending test group starts its next attempt: its nodes are free and its test can run.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroup
func (r *Reconciler) planStart(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	currentPendingTestGroup *incidentv1alpha1.TestGroupStatus,
	runningTestGroupNodes map[string]bool,
	states map[string]nodeState,
) (bool, error) {
	for _, nodeName := range currentPendingTestGroup.Nodes {
		if runningTestGroupNodes[nodeName] {
			return false, nil
		}
	}

	isBlocked, err := r.checkPendingTestGroupBlocked(ctx, validationRequest, currentPendingTestGroup, states)
	if err != nil {
		return false, fmt.Errorf("failed to check whether the test group can start: %w", err)
	}

	if isBlocked {
		return false, nil
	}

	validationTest, unsupported := r.testOf(currentPendingTestGroup)
	if validationTest == nil || unsupported != "" {
		currentPendingTestGroup.Phase = incidentv1alpha1.ValidationPhaseFailed
		recordResults(validationRequest, currentPendingTestGroup, testReport{
			outcome: incidentv1alpha1.ValidationOutcomeUnknown,
			message: unsupported,
		})

		return false, nil
	}

	for _, nodeName := range currentPendingTestGroup.Nodes {
		runningTestGroupNodes[nodeName] = true
	}

	return true, nil
}

// occupiedNodes returns the nodes of the running test groups and of the groups whose old test object still exists.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.occupiedNodes
func (r *Reconciler) occupiedNodes(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) (map[string]bool, error) {
	nodeNames := make(map[string]bool)

	for i := range validationRequest.Status.TestGroups {
		group := &validationRequest.Status.TestGroups[i]
		if group.Phase != incidentv1alpha1.ValidationPhaseRunning {
			held, err := r.awaitingTestObjectDeletion(ctx, validationRequest, group)
			if err != nil {
				return nil, fmt.Errorf("failed to check the last attempt of test group %s: %w", group.Name, err)
			}

			if !held {
				continue
			}
		}

		for _, nodeName := range group.Nodes {
			nodeNames[nodeName] = true
		}
	}

	return nodeNames, nil
}

// awaitingTestObjectDeletion reports whether the old test object of a retry or an interrupted attempt still exists.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.awaitingProviderDeletion
func (r *Reconciler) awaitingTestObjectDeletion(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	group *incidentv1alpha1.TestGroupStatus,
) (bool, error) {
	previous, found := lastAttempt(group)
	if !found {
		return false, nil
	}

	isRetry := group.Phase == incidentv1alpha1.ValidationPhasePending
	if !isRetry && !interrupted(previous.FailureReason) {
		return false, nil
	}

	return r.testObjectRemains(ctx, validationRequest, previous)
}

// checkPendingTestGroupBlocked reports whether a pending test group cannot start: a node is deleted or is not ready.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.checkPendingTestGroupBlocked
func (r *Reconciler) checkPendingTestGroupBlocked(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	currentPendingTestGroup *incidentv1alpha1.TestGroupStatus,
	states map[string]nodeState,
) (bool, error) {
	deletedNodes, nodesFailingReadiness, err := r.fetchDeletedAndNotReadyNodes(
		ctx,
		validationRequest,
		currentPendingTestGroup,
		states,
	)
	if err != nil {
		return false, fmt.Errorf("failed to check the nodes of the test group: %w", err)
	}

	if len(deletedNodes) > 0 {
		nextPhase := removeDeletedNodesFromTestGroup(ctx, validationRequest, currentPendingTestGroup, deletedNodes, r.Tests)
		if nextPhase == incidentv1alpha1.ValidationPhaseFailed {
			recordResults(validationRequest, currentPendingTestGroup, testReport{
				outcome: incidentv1alpha1.ValidationOutcomeUnknown,
				message: "nodes of the run were deleted: " + strings.Join(deletedNodes, ", "),
			})
		}

		if nextPhase != incidentv1alpha1.ValidationPhasePending {
			return true, nil
		}
	}

	return len(nodesFailingReadiness) > 0, nil
}
