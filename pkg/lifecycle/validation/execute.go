package validation

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// execute is step 4: it deletes the test resources of the cleanup, and starts the planned attempts.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunning
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.persistAndCleanup
func (r *Reconciler) execute(ctx context.Context, d decision) (*v1alpha1.ValidationRequestStatus, time.Duration,
	error) {
	if d.err != nil {
		for _, object := range d.cleanup {
			if err := r.deleteTestGroupObject(ctx, object.test, object.name); err != nil {
				klog.FromContext(ctx).Error(err, "Failed to clean up finished TestGroup objects")
			}
		}

		return nil, 0, fmt.Errorf("failed to decide the running test groups: %w", d.err)
	}

	for _, object := range d.cleanup {
		if err := r.deleteTestGroupObject(ctx, object.test, object.name); err != nil {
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

	return &validationRequest.Status, r.getNextTestGroupTimeout(validationRequest), nil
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

	if _, err := kubeclient.ApplyControlled(ctx, r.Client, r.APIReader, validationRequest, u, Name); err != nil {
		return fmt.Errorf("failed to apply the test resource %s: %w", u.GetName(), err)
	}

	klog.FromContext(ctx).Info("TestGroup running", "testGroup", group.Name, "kind", u.GetKind(),
		"object", u.GetName(), "tests", group.Tests, "nodes", group.Nodes, "attempt", len(group.Attempts)+1)

	now := metav1.Now()
	group.Attempts = append(group.Attempts, v1alpha1.AttemptStatus{
		ObjectName: u.GetName(),
		Phase:      v1alpha1.ValidationPhaseRunning,
		StartTime:  &now,
	})
	group.Phase = v1alpha1.ValidationPhaseRunning

	return nil
}

// getNextTestGroupTimeout returns the time until the next timeout of a running attempt, or 0 for none.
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

// testGroupTimeoutRemaining returns the time until the attempt of g times out (at least 1s), or 0 for no timeout.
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
