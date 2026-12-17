package controller

// This file is the business logic of steps 2 and 4 after the failures are resolved: it validates the node, the
// Revalidate step of the design document. The revalidation section keeps the tests, in place of the validation
// annotation of the Node. The section and the condition Revalidated record the ValidationRequest and its outcome. Then
// the quarantine stage, not the lifecycle stage, lifts the quarantine (see release.go of the quarantine controller).

import (
	"context"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// decideRevalidation is step 2 after the failures are resolved. A decided ValidationRequest keeps its section, until a
// cancel that is newer than the decision. A node with no test, or with no full drain, gets no validation: the decision
// has no request, and step 4 gives Stopped. Then the quarantine stage releases the node. Else the decision is the
// request with the tests that the stage kept, its name and the time of the decision.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.triggerValidationOnUnquarantine
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.FetchValidationTestsFromQuarantineSession
func decideRevalidation(incident *v1alpha1.Incident) *v1alpha1.RevalidationStatus {
	current := incident.Status.Revalidation
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRevalidated)

	cancelled := condition != nil && condition.Reason == v1alpha1.ReasonCancelled
	if current != nil && current.Request != "" &&
		(!cancelled || current.ObservedGeneration >= condition.ObservedGeneration) {
		return current
	}

	var tests []string
	if current != nil {
		tests = current.Tests
	}

	switch {
	case len(tests) == 0:
		return nil
	case !v1alpha1.FullDrain(&incident.Status):
		return &v1alpha1.RevalidationStatus{Tests: tests}
	}

	return &v1alpha1.RevalidationStatus{Request: stage.RequestName(incident.Name), Tests: tests,
		StartTime: new(metav1.Now()), ObservedGeneration: incident.Generation}
}

// execute is step 4. After the resolution of the failures, it creates the ValidationRequest of a new decision, and it
// follows the request of a revalidation in progress. It returns the condition Revalidated, or Stopped for a decision
// with no request. While a failure is open, it does nothing.
func (r *Reconciler) execute(ctx context.Context, incident *v1alpha1.Incident,
	decision *v1alpha1.RevalidationStatus) (metav1.Condition, time.Duration, error) {
	if !v1alpha1.IncidentResolved(&incident.Spec) {
		return metav1.Condition{}, 0, nil
	}

	switch {
	case decision == nil || decision.Request == "":
		return revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped, stopMessage(incident)), 0,
			nil
	case v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRevalidated) == v1alpha1.ReasonInProgress:
		return r.advanceRevalidation(ctx, incident, decision)
	default:
		// The decision is new: the stage has no condition, or a cancel that is older than the decision.
		return r.createValidationRequestIfRequested(ctx, incident, decision)
	}
}

// stopMessage says why the node gets no validation: it has no test, or the drain did not move the pods of the whole
// node.
func stopMessage(incident *v1alpha1.Incident) string {
	revalidation, drain := incident.Status.Revalidation, incident.Status.Drain

	switch {
	case revalidation == nil || len(revalidation.Tests) == 0:
		return "No rule of the RemediationPolicies with tests matched a failure of the quarantine: the node gets no " +
			"validation"
	case drain != nil && len(drain.Devices) > 0:
		return "The drain moved only the pods of " + stage.DeviceNames(drain.Devices) + ": the node gets no validation"
	default:
		return "The drain of the node did not complete: it gets no validation"
	}
}

// createValidationRequestIfRequested creates the ValidationRequest of the decision, with the tests that the stage
// kept, and returns Revalidated InProgress. It creates the first request of a revalidation, and a request that is gone
// again. When another object holds the name, the pass fails, and the next pass tries again.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.createValidationRequestIfRequested
func (r *Reconciler) createValidationRequestIfRequested(ctx context.Context, incident *v1alpha1.Incident,
	decision *v1alpha1.RevalidationStatus) (metav1.Condition, time.Duration, error) {
	request, err := r.validations.Create(ctx, incident, decision.Request, decision.Tests)
	if err != nil {
		return metav1.Condition{}, 0, fmt.Errorf("failed to create the ValidationRequest of node %s: %w",
			incident.Name, err)
	}

	klog.FromContext(ctx).Info("Created ValidationRequest", "node", incident.Name, "request", request.Name,
		"tests", decision.Tests)

	return revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
		fmt.Sprintf("Waiting for the ValidationRequest %s to run %s on the node", request.Name,
			strings.Join(decision.Tests, ", "))), 0, nil
}

// advanceRevalidation reads the ValidationRequest of a revalidation in progress, and returns its end. A request that
// is gone runs again: the stage creates it again with the same tests. The lifecycle-manager removes a deleted request
// from the validation session of the node instead. After a failure, the design document tries the next step of the
// recovery ladder, which the stages do not do yet.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRunning
func (r *Reconciler) advanceRevalidation(ctx context.Context, incident *v1alpha1.Incident,
	current *v1alpha1.RevalidationStatus) (metav1.Condition, time.Duration, error) {
	state, message, err := r.validations.State(ctx, incident, current.Request)
	if err != nil {
		return metav1.Condition{}, 0, err
	}

	var revalidated metav1.Condition

	switch state {
	case requests.StateInProgress:
		return metav1.Condition{}, 0, nil
	case requests.StateNotFound:
		klog.FromContext(ctx).Info("The ValidationRequest of the revalidation in progress is gone: the stage "+
			"creates it again", "node", incident.Name, "request", current.Request)

		return r.createValidationRequestIfRequested(ctx, incident, current)
	case requests.StateSucceeded:
		revalidated = revalidatedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			fmt.Sprintf("The node passed %s in the ValidationRequest %s", strings.Join(current.Tests, ", "),
				current.Request))
	case requests.StateFailed:
		revalidated = revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed, message)
	}

	klog.FromContext(ctx).V(2).Info("The ValidationRequest of a revalidation ended", "node", incident.Name,
		"request", current.Request, "requestState", state, "reason", revalidated.Reason)

	return revalidated, 0, nil
}

// revalidatedCondition returns the condition Revalidated of the Incident.
func revalidatedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionRevalidated, status, reason, message)
}
