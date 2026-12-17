package validation

// This file is step 2 of a pass: the decision of the status of a ValidationRequest, with the reads of the end of the
// attempts. The status writes of the lifecycle-manager moved to steps 3 and 5. Its deletions and the start of the
// attempts moved to step 4.

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// decide is step 2. It returns the decided status of validationRequest, on a copy. It builds the test groups of a new
// request, and reads the end of the running attempts from their test resources. An ended request keeps its status. A
// test group whose test resource the step cannot read stops the decision: the decision keeps the recorded status, and
// carries the error to step 4. Step 4 then deletes the test resources of the finished attempts, as
// cleanupAfterReconcileFailure does, and returns the error.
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

	return decided, nil
}

// reconcileInit starts a new request: the phase Pending, with the start time. It runs the Pending phase in the same
// step, so the first record of a request with free nodes has its test groups.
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

// reconcilePending builds the test groups of a pending request. The request skips its deleted nodes. It ends with no
// Running phase when:
//   - none of its nodes exists: it succeeds, whatever the BatchFailurePolicy;
//   - the request skips every test for its batch minimum: it succeeds;
//   - a test cannot run on a target: it fails (see [buildInitialTestGroups]).
//
// A new request stays Pending while another request holds one of its nodes. `initializing` is true for a new request:
// step 1 checks the nodes of a request that is Pending already.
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

// reconcileRunning updates the running test groups from their test resources. Step 4 starts the pending test groups.
// The lifecycle-manager also limits the number of running test groups with maxConcurrentGroups. This controller has
// no such limit. After a test group fails, no other test group starts.
//
// The request ends when no test group runs, and no test group is pending or one failed. It fails when a test group
// failed, unless the request skipped all of its nodes.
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
// Step 4 of the pass after the record deletes the test resources of the finished attempts.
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

// transitionValidationRequestToRunning decides the phase Running for the test groups of the request. Step 4 of the
// pass after the record starts them.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.transitionValidationRequestToRunning
func (r *Reconciler) transitionValidationRequestToRunning(validationRequest *v1alpha1.ValidationRequest,
	deletedNodes []string, skippedTests []string) {
	validationRequest.Status.Phase = v1alpha1.ValidationPhaseRunning
	validationRequest.Status.Skipped = buildSkippedStatus(validationRequest.Status.Skipped, deletedNodes, skippedTests)

	// The claim comes before the record of the phase Running, as the lifecycle-manager sets its annotation first.
	r.claim(validationRequest)
}

// reconcileTestGroups updates the running test groups, and reports which phases the test groups have then.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileTestGroups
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
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunningTestGroup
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
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunningTestGroup
func attemptTimedOut(attempt *v1alpha1.AttemptStatus, timeout time.Duration) bool {
	return timeout > 0 && time.Since(attempt.StartTime.Time) >= timeout
}

// checkAttemptObjectStatus reads the status of the test resource of an attempt. A test resource that does not exist
// reads as a failure. A finished attempt whose test resource the controller deleted looks the same. So it reports a
// failure only when the request is current.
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

// finalizeTestGroupAttempt ends the attempt of the test group. When the test group ends, it records the result of
// its test: the report of a passed attempt, or of the last failed attempt. A test group that succeeds because the
// request skipped its test records no result.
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

// checkValidationRequestIsCurrent reads the request from the API server, and returns an error when the cached request
// is stale. A stale request can fail an attempt that passed, and create a test resource for a retry that no status
// records.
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
