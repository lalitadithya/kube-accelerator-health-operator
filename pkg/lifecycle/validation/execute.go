package validation

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// execute is step 4: it deletes the test resources of the cleanup, and starts the planned attempts.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.reconcileRunning
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.persistAndCleanup
func (r *Reconciler) execute(ctx context.Context, _ *v1alpha1.ValidationRequest,
	d decision) (*v1alpha1.ValidationRequestStatus, time.Duration, error) {
	if d.err != nil {
		for _, object := range d.cleanup {
			if err := r.deleteTestGroupObject(ctx, object.test, object.name); err != nil {
				klog.FromContext(ctx).Error(err, "Failed to clean up finished TestGroup objects")
			}
		}

		return nil, 0, d.err
	}

	for _, object := range d.cleanup {
		if err := r.deleteTestGroupObject(ctx, object.test, object.name); err != nil {
			return nil, 0, err
		}
	}

	validationRequest := d.request.DeepCopy()

	for _, start := range d.starts {
		group := &validationRequest.Status.TestGroups[start.group]
		if err := r.startAttempt(ctx, validationRequest, group, start.object); err != nil {
			return nil, 0, err
		}
	}

	return &validationRequest.Status, r.getNextTestGroupTimeout(validationRequest), nil
}

// startAttempt creates the test resource of a planned attempt of group, and records the attempt as Running.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.startPendingTestGroup
func (r *Reconciler) startAttempt(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	group *v1alpha1.TestGroupStatus, object testObject) error {
	if err := r.createTestGroupObject(ctx, validationRequest, group, object.test, object.name); err != nil {
		return fmt.Errorf("creating test resource for group %q: %w", group.Name, err)
	}

	klog.FromContext(ctx).Info("TestGroup running", "testGroup", group.Name, "kind", object.test.gvk.Kind,
		"object", object.name, "tests", group.Tests, "nodes", group.Nodes, "attempt", len(group.Attempts)+1)

	now := metav1.Now()
	group.Attempts = append(group.Attempts, v1alpha1.AttemptStatus{
		ObjectName: object.name,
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
