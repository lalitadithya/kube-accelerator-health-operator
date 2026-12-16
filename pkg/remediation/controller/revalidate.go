package controller

// This file is the validation of a node after its failures are resolved, the Revalidate step of the design document.
// It is the post-remediation validation of the fault-quarantine of NVSentinel: triggerValidationOnUnquarantine and
// createValidationRequestIfRequested of reconciler.go create the ValidationRequest when the last failure of the
// quarantine session recovers after a full drain, with the tests of every failure of the session. The quarantine stage
// keeps the tests in the quarantine section, as fault-quarantine keeps them in the validation annotation of the Node.
// The revalidation section of the status of the Incident records the ValidationRequest, and the condition Revalidated
// reports the validation. The quarantine stage, not the lifecycle stage, then lifts the quarantine (see release.go of
// the quarantine controller).

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/revalidation"
)

// revalidate is step 5: the validation of a node whose failures are resolved. The condition Revalidated is the state of
// the revalidation. A node with no condition gets its ValidationRequest, with the tests that its quarantine kept, and a
// revalidation in progress reads its request. A revalidation that ended is final: the stage runs only the first step of
// the recovery ladder yet, so a failed revalidation does not start the next step. The quarantine stage releases the
// node of a resolved Incident when no ValidationRequest of the node is unfinished or failed.
func (r *Reconciler) revalidate(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	current := incident.Status.Revalidation

	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRevalidated) {
	case "", v1alpha1.ReasonCancelled:
		// A revalidation that the end of an earlier quarantine cancelled runs again.
		return r.createValidationRequestIfRequested(ctx, incident)
	case v1alpha1.ReasonInProgress:
		// The create records the section with the condition, in one write.
		if current == nil || current.Request == "" {
			return r.createValidationRequestIfRequested(ctx, incident)
		}

		return reconcile.Result{}, r.advanceRevalidation(ctx, incident, current)
	default:
		return reconcile.Result{}, nil // the revalidation ended
	}
}

// createValidationRequestIfRequested creates the ValidationRequest of the revalidation with the tests that the
// quarantine kept (createValidationRequestIfRequested of fault-quarantine), and records it with the condition
// Revalidated InProgress
// in the one write of the pass. A node with no test, or whose drain did not move the pods of the whole node, gets no
// request, as fault-quarantine creates no ValidationRequest for a session with no test, or with no full drain
// (FetchValidationTestsFromQuarantineSession): the revalidation records Stopped, and the quarantine stage releases the
// node. recheckBeforeCreate reads the Incident again before the create, as before the create of a RemediationRequest: a
// node whose quarantine ended is not tested, because the design document runs a revalidation on a quarantined node
// only.
func (r *Reconciler) createValidationRequestIfRequested(ctx context.Context, incident *v1alpha1.Incident) (
	reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	var tests []string
	if q := incident.Status.Quarantine; q != nil {
		tests = q.Tests
	}

	if len(tests) == 0 {
		logger.V(2).Info("No rule set with tests matched a failure of the node: it gets no validation",
			"node", incident.Name)

		return reconcile.Result{}, r.recordRevalidation(ctx, incident, nil, revalidatedCondition(incident,
			metav1.ConditionFalse, v1alpha1.ReasonStopped, "No rule of the RemediationPolicies with tests matched a "+
				"failure of the quarantine: the node gets no validation"))
	}

	if !v1alpha1.FullDrain(&incident.Status) {
		message := "The drain of the node did not complete: it gets no validation"
		if drain := incident.Status.Drain; drain != nil && len(drain.Devices) > 0 {
			message = "The drain moved only the pods of " + drainedDevices(drain) + ": the node gets no validation"
		}

		logger.V(2).Info("The node had no full drain: it gets no validation", "node", incident.Name)

		return reconcile.Result{}, r.recordRevalidation(ctx, incident, &v1alpha1.RevalidationStatus{Tests: tests},
			revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped, message))
	}

	if create, err := r.recheckBeforeCreate(ctx, incident, "ValidationRequest"); !create || err != nil {
		return reconcile.Result{}, err
	}

	request, err := r.validations.Create(ctx, incident, revalidation.Name(incident.Name), tests)
	if errors.Is(err, revalidation.ErrRequestOwnerMismatch) {
		logger.Error(err, "The revalidation waits for the name of its ValidationRequest", "node", incident.Name)

		return waitResult(), nil
	}

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to create the ValidationRequest of node %s: %w", incident.Name,
			err)
	}

	logger.Info("Created ValidationRequest", "node", incident.Name, "request", request.Name, "tests", tests)

	return reconcile.Result{}, r.recordRevalidation(ctx, incident, &v1alpha1.RevalidationStatus{
		Request:   request.Name,
		Tests:     tests,
		StartTime: new(request.CreationTimestamp),
	}, revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
		fmt.Sprintf("Waiting for the ValidationRequest %s to run %s on the node", request.Name,
			strings.Join(tests, ", "))))
}

// advanceRevalidation reads the ValidationRequest of a revalidation in progress, as advanceRunning reads the
// RemediationRequest of a remediation in progress. A request in progress waits: its next change queues the node. A
// request that succeeded gives the condition Revalidated True. A request that failed gives the condition Revalidated
// False with the reason Failed. A request that someone deleted gives the reason Stopped: the node gets no validation,
// as the deletion of a request removes it from the validation session of the node in the lifecycle-manager. The design
// document then tries the next step of the recovery ladder after a failure, which the stages do not do yet.
func (r *Reconciler) advanceRevalidation(ctx context.Context, incident *v1alpha1.Incident,
	current *v1alpha1.RevalidationStatus) error {
	state, message, err := r.validations.State(ctx, incident, current.Request)
	if err != nil {
		return err
	}

	var revalidated metav1.Condition

	switch state {
	case revalidation.StateInProgress:
		return nil
	case revalidation.StateSucceeded:
		revalidated = revalidatedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			fmt.Sprintf("The node passed %s in the ValidationRequest %s", strings.Join(current.Tests, ", "),
				current.Request))
	case revalidation.StateFailed:
		revalidated = revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed, message)
	case revalidation.StateNotFound:
		revalidated = revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped,
			message+": the node gets no validation")
	}

	klog.FromContext(ctx).V(2).Info("The ValidationRequest of a revalidation ended", "node", incident.Name,
		"request", current.Request, "requestState", state, "reason", revalidated.Reason)

	return r.recordRevalidation(ctx, incident, current, revalidated)
}

// recordRevalidation writes the revalidation section of the Incident and the condition Revalidated, in the one write
// of the pass.
func (r *Reconciler) recordRevalidation(ctx context.Context, incident *v1alpha1.Incident,
	rec *v1alpha1.RevalidationStatus, condition metav1.Condition) error {
	if err := r.store.RecordRevalidation(ctx, incident, rec, condition); err != nil {
		return fmt.Errorf("failed to record the revalidation section of node %s: %w", incident.Name, err)
	}

	return nil
}

// revalidatedCondition returns the condition Revalidated of the Incident. It keeps the time of the last transition of
// the condition while its status stays.
func revalidatedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	conditions := append([]metav1.Condition(nil), incident.Status.Conditions...)

	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               v1alpha1.ConditionRevalidated,
		Status:             status,
		ObservedGeneration: incident.Generation,
		Reason:             reason,
		Message:            message,
	})

	return *meta.FindStatusCondition(conditions, v1alpha1.ConditionRevalidated)
}
