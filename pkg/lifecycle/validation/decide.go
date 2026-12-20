package validation

import (
	"context"
	"fmt"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// decide is step 2: it decides the status of a copy of validationRequest, and plans the actions of step 4.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.Reconcile
func (r *Reconciler) decide(ctx context.Context, validationRequest *v1alpha1.ValidationRequest) (decision, error) {
	decided := decision{request: validationRequest.DeepCopy()}

	var err error

	switch validationRequest.Status.Phase {
	case "":
		err = r.reconcileInit(ctx, decided.request)
	case v1alpha1.ValidationPhasePending:
		err = r.reconcilePending(ctx, decided.request, false)
	case v1alpha1.ValidationPhaseRunning:
		if decided.err = r.reconcileRunning(ctx, decided.request); decided.err != nil {
			decided.request = validationRequest
		}
	case v1alpha1.ValidationPhaseSucceeded, v1alpha1.ValidationPhaseFailed:
	}

	if err != nil {
		return decision{}, err
	}

	if !equality.Semantic.DeepEqual(decided.request.Status, validationRequest.Status) {
		return decided, nil
	}

	if err := r.planActions(ctx, &decided); err != nil {
		return decision{}, err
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
		return err
	}

	failed := slices.ContainsFunc(validationRequest.Status.TestGroups, func(g v1alpha1.TestGroupStatus) bool {
		return g.Phase == v1alpha1.ValidationPhaseFailed
	})
	if validationRequest.Status.Phase != v1alpha1.ValidationPhaseRunning || failed {
		return nil
	}

	return r.planStarts(ctx, d)
}

// reconcileInit starts a new request, and runs its Pending phase too, so that its first record has its test groups.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileInit
func (r *Reconciler) reconcileInit(ctx context.Context, validationRequest *v1alpha1.ValidationRequest) error {
	now := metav1.Now()
	validationRequest.Status.Phase = v1alpha1.ValidationPhasePending
	validationRequest.Status.StartTime = &now

	klog.FromContext(ctx).Info("ValidationRequest started", "trigger", validationRequest.Spec.Trigger,
		"nodes", validationRequest.TargetNodeNames(), "nodeGroups", nodeGroupTargets(validationRequest),
		"tests", validationRequest.Spec.Tests)

	return r.reconcilePending(ctx, validationRequest, true)
}

// reconcilePending builds the test groups of a pending request, or ends a request that has nothing to run.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcilePending
func (r *Reconciler) reconcilePending(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	initializing bool) error {
	existingNodes, deletedNodes, err := r.classifyPendingNodes(ctx, validationRequest)
	if err != nil {
		return err
	}

	if initializing {
		if held, err := r.nodesHeld(ctx, validationRequest, existingNodes); held || err != nil {
			return err
		}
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

// reconcileRunning updates the running test groups from their test resources, and ends a request that is done.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunning
func (r *Reconciler) reconcileRunning(ctx context.Context, validationRequest *v1alpha1.ValidationRequest) error {
	hasFailedTestGroups, hasRunningTestGroups, hasPendingTestGroups, err := r.reconcileTestGroups(ctx, validationRequest)
	if err != nil {
		return err
	}

	if !hasRunningTestGroups && (!hasPendingTestGroups || hasFailedTestGroups) {
		r.completeValidationRequest(ctx, validationRequest, terminalPhase(hasFailedTestGroups, validationRequest),
			nil, nil)
	}

	return nil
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

// reconcileRunningTestGroup ends the attempt of a test group when its node is gone, it finished, or it timed out.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunningTestGroup
func (r *Reconciler) reconcileRunningTestGroup(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, currentTestGroup *v1alpha1.TestGroupStatus) error {
	testGroupAttempt := &currentTestGroup.Attempts[len(currentTestGroup.Attempts)-1]

	testConfigForGroup, unsupported := r.testOf(currentTestGroup)
	if testConfigForGroup == nil || unsupported != "" {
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
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunningTestGroup
func attemptTimedOut(attempt *v1alpha1.AttemptStatus, timeout time.Duration) bool {
	return timeout > 0 && time.Since(attempt.StartTime.Time) >= timeout
}

// checkAttemptObjectStatus reads the test resource of an attempt, and reports a failure only for a current request.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.checkAttemptObjectStatus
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

// finalizeTestGroupAttempt ends the attempt, and records the result of a passed attempt or of a failed test group.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.finalizeTestGroupAttempt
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

// checkValidationRequestIsCurrent returns an error when the API server has a newer version of the cached request.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.checkValidationRequestIsCurrent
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

// terminalPhase returns Failed when a test group failed, unless the request skipped all of its nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: terminalPhase
func terminalPhase(hasFailedTestGroups bool, validationRequest *v1alpha1.ValidationRequest) v1alpha1.ValidationPhase {
	if hasFailedTestGroups && !allNodesSkipped(validationRequest) {
		return v1alpha1.ValidationPhaseFailed
	}

	return v1alpha1.ValidationPhaseSucceeded
}

// testOf returns the test of group, and why the controller cannot run it. A test group has one test.
func (r *Reconciler) testOf(group *v1alpha1.TestGroupStatus) (*test, string) {
	if len(group.Tests) == 0 {
		return nil, fmt.Sprintf("test group %s has no test", group.Name)
	}

	return r.Tests.get(group.Tests[0])
}

// finishedObjects returns the test resources of the finished attempts in the cache, and on an error those found first.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupFinishedTestGroupObjects
func (r *Reconciler) finishedObjects(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) ([]testObject, error) {
	var objects []testObject

	for i := range validationRequest.Status.TestGroups {
		group := &validationRequest.Status.TestGroups[i]

		objectName, finished := finishedAttemptObject(group)
		if !finished {
			continue
		}

		testCfg, unsupported := r.testOf(group)
		if testCfg == nil || unsupported != "" {
			continue
		}

		deleted, err := r.checkTestGroupObjectDeleted(ctx, testCfg, objectName)
		if err != nil {
			return objects, err
		}

		if !deleted {
			objects = append(objects, testObject{test: testCfg, name: objectName})
		}
	}

	return objects, nil
}

// finishedAttemptObject returns the name of the test resource of the last attempt of group, when that attempt ended.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupFinishedTestGroupObjects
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

// planStarts plans an attempt of each pending test group whose node is free.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroups
func (r *Reconciler) planStarts(ctx context.Context, d *decision) error {
	validationRequest := d.request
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
		object, err := r.planStart(ctx, validationRequest, &validationRequest.Status.TestGroups[pendingGroupIndex],
			runningTestGroupNodes)
		if err != nil {
			return err
		}

		if object != nil {
			d.starts = append(d.starts, attemptStart{group: pendingGroupIndex, object: *object})
		}
	}

	return nil
}

// planStart plans an attempt of a pending test group, and returns its test resource, or nil when it does not start.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroup
func (r *Reconciler) planStart(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	currentPendingTestGroup *v1alpha1.TestGroupStatus, runningTestGroupNodes map[string]bool) (*testObject, error) {
	if anyNodeIn(currentPendingTestGroup.Nodes, runningTestGroupNodes) {
		return nil, nil
	}

	isBlocked, blockedByPendingDeletion, err := r.checkPendingTestGroupBlocked(ctx, validationRequest,
		currentPendingTestGroup)
	if err != nil {
		return nil, err
	}

	if isBlocked {
		if blockedByPendingDeletion {
			for _, n := range currentPendingTestGroup.Nodes {
				runningTestGroupNodes[n] = true
			}
		}

		return nil, nil
	}

	testCfg, unsupported := r.testOf(currentPendingTestGroup)
	if testCfg == nil || unsupported != "" {
		currentPendingTestGroup.Phase = v1alpha1.ValidationPhaseFailed
		recordResults(validationRequest, currentPendingTestGroup,
			testReport{outcome: v1alpha1.ValidationOutcomeUnknown, message: unsupported})

		return nil, nil
	}

	for _, n := range currentPendingTestGroup.Nodes {
		runningTestGroupNodes[n] = true
	}

	return &testObject{test: testCfg, name: attemptObjectName(validationRequest.Name, currentPendingTestGroup.Name,
		len(currentPendingTestGroup.Attempts)+1)}, nil
}

// anyNodeIn reports whether one of nodes is in set.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroup
func anyNodeIn(nodes []string, set map[string]bool) bool {
	for _, n := range nodes {
		if set[n] {
			return true
		}
	}

	return false
}

// checkPendingTestGroupBlocked reports whether a pending test group cannot start, and whether it holds its node.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.checkPendingTestGroupBlocked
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
			return false, false, fmt.Errorf("checking previous attempt %q is deleted: %w", previousAttempt.ObjectName,
				err)
		}

		blockedByPendingDeletion = !deleted
	}

	return blockedByPendingDeletion, blockedByPendingDeletion, nil
}
