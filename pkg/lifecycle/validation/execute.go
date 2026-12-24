package validation

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

// cleanupRequeue is the longest time to the next pass of a running request whose test objects the cleanup deletes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: providerCleanupRequeue
const cleanupRequeue = 30 * time.Second

// execute is step 4: it deletes the test objects of the cleanup, and starts the planned attempts until a start fails.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunning
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.persistAndCleanup
func (r *Reconciler) execute(
	ctx context.Context,
	decision decision,
) (*incidentv1alpha1.ValidationRequestStatus, time.Duration, error) {
	if decision.err != nil {
		for _, object := range decision.cleanup {
			if err := r.deleteTestObject(ctx, object); err != nil {
				klog.FromContext(ctx).Error(err, "Failed to clean up finished TestGroup objects")
			}
		}

		return nil, 0, fmt.Errorf("failed to decide the running test groups: %w", decision.err)
	}

	for _, object := range decision.cleanup {
		if err := r.deleteTestObject(ctx, object); err != nil {
			return nil, 0, fmt.Errorf("failed to clean up the finished attempts: %w", err)
		}
	}

	validationRequest := decision.request.DeepCopy()

	for i := range validationRequest.Status.TestGroups {
		group := &validationRequest.Status.TestGroups[i]
		if !slices.Contains(decision.groupsToStart, group.Name) {
			continue
		}

		if err := r.startAttempt(ctx, validationRequest, group); err != nil {
			return nil, 0, fmt.Errorf("failed to start an attempt of test group %s: %w", group.Name, err)
		}

		if group.Phase == incidentv1alpha1.ValidationPhaseFailed {
			logger := klog.FromContext(ctx)
			logger.Info("Started no other test group: the request fails", "testGroup", group.Name)

			break
		}
	}

	return &validationRequest.Status, r.nextRequeueAfter(validationRequest, len(decision.cleanup) > 0), nil
}

// startAttempt applies the test object of the next attempt of group, and records the attempt from the object creation.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroup
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.createTestGroupObject
func (r *Reconciler) startAttempt(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	group *incidentv1alpha1.TestGroupStatus,
) error {
	testObject, err := r.renderTestGroupObject(validationRequest, group)
	if err != nil {
		return fmt.Errorf("failed to render the test object: %w", err)
	}

	noBlockOwnerDeletion := controllerutil.WithBlockOwnerDeletion(false)

	err = ctrl.SetControllerReference(validationRequest, testObject, r.Scheme(), noBlockOwnerDeletion)
	if err != nil {
		return fmt.Errorf("failed to set the owner of the test object: %w", err)
	}

	now := metav1.Now()
	attempt := incidentv1alpha1.AttemptStatus{
		ObjectName:       testObject.GetName(),
		ObjectAPIVersion: testObject.GetAPIVersion(),
		ObjectKind:       testObject.GetKind(),
		Phase:            incidentv1alpha1.ValidationPhaseRunning,
		StartTime:        &now,
	}

	_, err = kubeclient.ApplyControlled(
		ctx,
		r.Client,
		r.APIReader,
		validationRequest,
		testObject,
		Name,
		client.FieldValidation(metav1.FieldValidationStrict),
	)

	var status apierrors.APIStatus

	isBadRequestStatus := apierrors.IsBadRequest(err) && errors.As(err, &status)
	fieldRefused := isBadRequestStatus && strings.Contains(status.Status().Message, "strict decoding error")

	logger := klog.FromContext(ctx)

	switch {
	case fieldRefused:
		logger.Info("TestGroup failed: the API server refuses a field of the test object",
			"testGroup", group.Name,
			"kind", testObject.GetKind(),
			"object", testObject.GetName(),
			"err", err)

		attempt.Phase = incidentv1alpha1.ValidationPhaseFailed
		attempt.FailureReason = incidentv1alpha1.ValidationFailureTestFailed
		attempt.EndTime = &now
		group.Attempts = append(group.Attempts, attempt)
		group.Phase = incidentv1alpha1.ValidationPhaseFailed
		recordResults(validationRequest, group, testReport{
			outcome: incidentv1alpha1.ValidationOutcomeUnknown,
			message: status.Status().Message,
		})

		return nil
	case err != nil:
		return fmt.Errorf("failed to apply the test object %s: %w", testObject.GetName(), err)
	}

	created := testObject.GetCreationTimestamp()
	attempt.StartTime = &created

	logger.Info("TestGroup running",
		"testGroup", group.Name,
		"kind", testObject.GetKind(),
		"object", testObject.GetName(),
		"tests", group.Tests,
		"nodes", group.Nodes,
		"attempt", len(group.Attempts)+1)

	group.Attempts = append(group.Attempts, attempt)
	group.Phase = incidentv1alpha1.ValidationPhaseRunning

	return nil
}

// nextRequeueAfter returns the time to the next check of a running attempt, or to an earlier timeout or fallback.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.nextRequeueAfter
func (r *Reconciler) nextRequeueAfter(
	validationRequest *incidentv1alpha1.ValidationRequest,
	pendingCleanup bool,
) time.Duration {
	isPending := validationRequest.Status.Phase == incidentv1alpha1.ValidationPhasePending
	isRunning := validationRequest.Status.Phase == incidentv1alpha1.ValidationPhaseRunning
	readinessRechecks := r.readinessApplies(validationRequest) && (isPending || isRunning)

	var nextTestGroupTimeout time.Duration

	switch {
	case pendingCleanup && isRunning:
		nextTestGroupTimeout = min(cleanupRequeue, r.CheckPeriod)
	case readinessRechecks:
		nextTestGroupTimeout = readiness.RecheckPeriod
	}

	for _, currentTestGroup := range validationRequest.Status.TestGroups {
		remaining := min(r.testGroupTimeoutRemaining(currentTestGroup), r.CheckPeriod)

		isSooner := nextTestGroupTimeout == 0 || remaining < nextTestGroupTimeout
		if remaining > 0 && isSooner {
			nextTestGroupTimeout = remaining
		}
	}

	return nextTestGroupTimeout
}

// testGroupTimeoutRemaining returns the time until the attempt of group times out (at least 1s), or 0 for no known run.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.testGroupTimeoutRemaining
func (r *Reconciler) testGroupTimeoutRemaining(group incidentv1alpha1.TestGroupStatus) time.Duration {
	if group.Phase != incidentv1alpha1.ValidationPhaseRunning {
		return 0
	}

	validationTest, _ := r.testOf(&group)
	if validationTest == nil {
		return 0
	}

	attempt := group.Attempts[len(group.Attempts)-1]

	remaining := time.Until(attempt.StartTime.Add(validationTest.spec.Timeout.Duration))
	if remaining <= 0 {
		remaining = time.Second
	}

	return remaining
}
