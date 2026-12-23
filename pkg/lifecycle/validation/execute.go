package validation

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

// cleanupRequeue is the longest time to the next pass of a running request whose test resources the cleanup deletes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: providerCleanupRequeue
const cleanupRequeue = 30 * time.Second

// execute is step 4: it deletes the test resources of the cleanup, and starts the planned attempts.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunning
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.persistAndCleanup
func (r *Reconciler) execute(ctx context.Context, d decision) (*v1alpha1.ValidationRequestStatus, time.Duration,
	error) {
	if d.err != nil {
		for _, object := range d.cleanup {
			if err := r.deleteTestObject(ctx, object); err != nil {
				klog.FromContext(ctx).Error(err, "Failed to clean up finished TestGroup objects")
			}
		}

		return nil, 0, fmt.Errorf("failed to decide the running test groups: %w", d.err)
	}

	for _, object := range d.cleanup {
		if err := r.deleteTestObject(ctx, object); err != nil {
			return nil, 0, fmt.Errorf("failed to clean up the finished attempts: %w", err)
		}
	}

	validationRequest := d.request.DeepCopy()

	for _, index := range d.starts {
		group := &validationRequest.Status.TestGroups[index]
		if err := r.startAttempt(ctx, validationRequest, group); err != nil {
			return nil, 0, fmt.Errorf("failed to start an attempt of test group %s: %w", group.Name, err)
		}
	}

	return &validationRequest.Status, r.nextRequeueAfter(validationRequest, len(d.cleanup) > 0), nil
}

// startAttempt applies the test resource of the next attempt of group, which the request controls, and records it.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroup
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.createTestGroupObject
func (r *Reconciler) startAttempt(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	group *v1alpha1.TestGroupStatus) error {
	u, err := r.renderTestGroupObject(validationRequest, group)
	if err != nil {
		return fmt.Errorf("failed to render the test resource: %w", err)
	}

	if err := ctrl.SetControllerReference(validationRequest, u, r.Scheme(),
		controllerutil.WithBlockOwnerDeletion(false)); err != nil {
		return fmt.Errorf("failed to set the owner of the test resource: %w", err)
	}

	now := metav1.Now()
	attempt := v1alpha1.AttemptStatus{ObjectName: u.GetName(), ObjectAPIVersion: u.GetAPIVersion(),
		ObjectKind: u.GetKind(), Phase: v1alpha1.ValidationPhaseRunning, StartTime: &now}

	_, err = kubeclient.ApplyControlled(ctx, r.Client, r.APIReader, validationRequest, u, Name,
		client.FieldValidation(metav1.FieldValidationStrict))

	var status apierrors.APIStatus

	switch {
	case apierrors.IsBadRequest(err) && errors.As(err, &status) &&
		strings.Contains(status.Status().Message, "strict decoding error"):
		klog.FromContext(ctx).Info("TestGroup failed: the API server refuses a field of the test resource",
			"testGroup", group.Name, "kind", u.GetKind(), "object", u.GetName(), "error", err)

		attempt.Phase, attempt.FailureReason, attempt.EndTime = v1alpha1.ValidationPhaseFailed,
			v1alpha1.ValidationFailureTestFailed, &now
		group.Attempts = append(group.Attempts, attempt)
		group.Phase = v1alpha1.ValidationPhaseFailed
		recordResults(validationRequest, group, testReport{outcome: v1alpha1.ValidationOutcomeUnknown,
			message: status.Status().Message})

		return nil
	case err != nil:
		return fmt.Errorf("failed to apply the test resource %s: %w", u.GetName(), err)
	}

	klog.FromContext(ctx).Info("TestGroup running", "testGroup", group.Name, "kind", u.GetKind(),
		"object", u.GetName(), "tests", group.Tests, "nodes", group.Nodes, "attempt", len(group.Attempts)+1)

	group.Attempts = append(group.Attempts, attempt)
	group.Phase = v1alpha1.ValidationPhaseRunning

	return nil
}

// nextRequeueAfter returns the time to the next check of a running attempt, or to an earlier timeout or fallback.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.nextRequeueAfter
func (r *Reconciler) nextRequeueAfter(validationRequest *v1alpha1.ValidationRequest,
	pendingCleanup bool) time.Duration {
	var nextTestGroupTimeout time.Duration

	switch {
	case pendingCleanup && validationRequest.Status.Phase == v1alpha1.ValidationPhaseRunning:
		nextTestGroupTimeout = min(cleanupRequeue, r.CheckPeriod)
	case r.readinessApplies(validationRequest) && (validationRequest.Status.Phase == v1alpha1.ValidationPhasePending ||
		validationRequest.Status.Phase == v1alpha1.ValidationPhaseRunning):
		nextTestGroupTimeout = readiness.RecheckPeriod
	}

	for _, currentTestGroup := range validationRequest.Status.TestGroups {
		remaining := min(r.testGroupTimeoutRemaining(currentTestGroup), r.CheckPeriod)
		if remaining > 0 && (nextTestGroupTimeout == 0 || remaining < nextTestGroupTimeout) {
			nextTestGroupTimeout = remaining
		}
	}

	return nextTestGroupTimeout
}

// testGroupTimeoutRemaining returns the time until the attempt of g times out (at least 1s), or 0 for no known run.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.testGroupTimeoutRemaining
func (r *Reconciler) testGroupTimeoutRemaining(g v1alpha1.TestGroupStatus) time.Duration {
	if g.Phase != v1alpha1.ValidationPhaseRunning {
		return 0
	}

	testCfg, _ := r.testOf(&g)
	if testCfg == nil {
		return 0
	}

	attempt := g.Attempts[len(g.Attempts)-1]

	remaining := time.Until(attempt.StartTime.Add(testCfg.spec.Timeout.Duration))
	if remaining <= 0 {
		remaining = time.Second
	}

	return remaining
}
