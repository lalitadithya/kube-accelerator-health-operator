package validation

// This file is step 4 of a pass: it acts on the status that step 3 recorded. It deletes the test resources of the
// finished attempts, and starts an attempt of each pending test group whose node is free.

import (
	"context"
	"fmt"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// execute is step 4. It acts on the recorded status of d: step 2 did not change the status of the request of the
// pass. The status records the end of each finished attempt, so their test resources can go: the deletions come
// first, also for an ended request. A running request with no failed test group then starts an attempt of each
// pending test group whose node is free. The deletions and the creates of a pass are one action: the step of the test
// groups.
//
// It returns the status with the new attempts, and the time until the timeout of the next running attempt. That
// deadline is the only requeue of the controller.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunning
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.persistAndCleanup
func (r *Reconciler) execute(ctx context.Context, _ *v1alpha1.ValidationRequest,
	d decision) (*v1alpha1.ValidationRequestStatus, time.Duration, error) {
	validationRequest := d.request.DeepCopy()

	if d.err != nil {
		r.cleanupAfterReconcileFailure(ctx, validationRequest)

		return nil, 0, d.err
	}

	if err := r.cleanupFinishedTestGroupObjects(ctx, validationRequest); err != nil {
		return nil, 0, err
	}

	failed := slices.ContainsFunc(validationRequest.Status.TestGroups, func(g v1alpha1.TestGroupStatus) bool {
		return g.Phase == v1alpha1.ValidationPhaseFailed
	})
	if validationRequest.Status.Phase == v1alpha1.ValidationPhaseRunning && !failed {
		if err := r.startPendingTestGroups(ctx, validationRequest); err != nil {
			return nil, 0, err
		}
	}

	return &validationRequest.Status, r.getNextTestGroupTimeout(validationRequest), nil
}

// cleanupAfterReconcileFailure deletes the test resources of the finished attempts that the status records. So a
// failure in one test group does not block the cleanup of the other test groups. It only logs its error, because the
// caller returns the error of the pass.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupAfterReconcileFailure
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupPersistedTestGroupObjects
func (r *Reconciler) cleanupAfterReconcileFailure(ctx context.Context, validationRequest *v1alpha1.ValidationRequest) {
	if err := r.cleanupFinishedTestGroupObjects(ctx, validationRequest); err != nil {
		klog.FromContext(ctx).Error(err, "Failed to clean up finished TestGroup objects")
	}
}

// cleanupFinishedTestGroupObjects deletes the test resources of the finished attempts. Call it only on a status that
// step 3 recorded: until then, a pass after a status conflict reads the result from the test resource.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.cleanupFinishedTestGroupObjects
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

// startPendingTestGroups starts an attempt of each pending test group whose node is free. The lifecycle-manager also
// stops at maxConcurrentGroups running test groups.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroups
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
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroup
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

// checkPendingTestGroupBlocked reports whether a pending test group cannot start. A deleted node can end the test
// group before it starts. The test resource of the previous attempt blocks the test group until the garbage collector
// deletes it, for example after a foreground deletion. blockedByPendingDeletion is true then: the test group holds its
// node as a running test group does.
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
			return false, false, fmt.Errorf("checking previous attempt %q is deleted: %w", previousAttempt.ObjectName, err)
		}

		blockedByPendingDeletion = !deleted
	}

	return blockedByPendingDeletion, blockedByPendingDeletion, nil
}

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.getNextTestGroupTimeout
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
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.testGroupTimeoutRemaining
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
