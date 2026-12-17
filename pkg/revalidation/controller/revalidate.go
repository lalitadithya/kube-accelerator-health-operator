package controller

// This file is the business logic of steps 2 and 4 after the failures are resolved: it validates the node, the
// Revalidate step of the design document. It ports the post-remediation validation of fault-quarantine:
// triggerValidationOnUnquarantine and createValidationRequestIfRequested. The revalidation section keeps the tests, in
// place of the validation annotation of the Node. The section and the condition Revalidated record the
// ValidationRequest and its outcome. Then the quarantine stage, not the lifecycle stage, lifts the quarantine (see
// release.go of the quarantine controller).

import (
	"context"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// decideRevalidation is step 2 after the failures are resolved. A revalidation with no request yet, or with a request
// that the end of an earlier quarantine cancelled, needs a decision. A node with no test, or with no full drain, gets
// no validation, as in FetchValidationTestsFromQuarantineSession of fault-quarantine: the decision is Stopped, and the
// quarantine stage releases the node. Else the decision is the validation with the tests that the stage kept: they are
// in the status already, so the decision does not change, and step 4 creates the ValidationRequest.
func decideRevalidation(incident *v1alpha1.Incident) (record, bool) {
	current := incident.Status.Revalidation
	recorded := record{Section: current}

	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRevalidated)
	if condition != nil {
		recorded.Condition = *condition

		// The create writes the section with the condition, so a condition with no request needs the create.
		if condition.Reason == v1alpha1.ReasonInProgress && current != nil && current.Request != "" {
			return recorded, false
		}
	}

	var tests []string
	if current != nil {
		tests = current.Tests
	}

	if len(tests) == 0 {
		return record{Condition: revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"No rule of the RemediationPolicies with tests matched a failure of the quarantine: the node gets no "+
				"validation")}, true
	}

	if !v1alpha1.FullDrain(&incident.Status) {
		message := "The drain of the node did not complete: it gets no validation"
		if drain := incident.Status.Drain; drain != nil && len(drain.Devices) > 0 {
			message = "The drain moved only the pods of " + stage.DeviceNames(drain.Devices) + ": the node gets no validation"
		}

		return record{Section: &v1alpha1.RevalidationStatus{Tests: tests},
			Condition: revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped, message)}, true
	}

	return recorded, false
}

// advance is step 4. After the resolution of the failures, it creates the ValidationRequest of a revalidation with no
// request. It follows the request of a revalidation in progress. While a failure is open, it does nothing.
func (r *Reconciler) advance(ctx context.Context, incident *v1alpha1.Incident,
	decision record) (stage.Execution[record], error) {
	if !v1alpha1.IncidentResolved(&incident.Spec) {
		return stage.Execution[record]{}, nil
	}

	current := decision.Section

	switch decision.Condition.Reason {
	case "", v1alpha1.ReasonCancelled:
		// A revalidation that the end of an earlier quarantine cancelled runs again.
		return r.createValidationRequestIfRequested(ctx, incident, current)
	case v1alpha1.ReasonInProgress:
		if current == nil || current.Request == "" {
			return r.createValidationRequestIfRequested(ctx, incident, current)
		}

		return r.advanceRevalidation(ctx, incident, current)
	default:
		return stage.Execution[record]{}, nil // the revalidation ended
	}
}

// createValidationRequestIfRequested creates the ValidationRequest with the tests that the stage kept, and returns
// Revalidated InProgress with the creation time of the request. It creates the first request of a revalidation, and a
// request that is gone again. When another object holds the name, the pass fails, and the next pass tries again.
func (r *Reconciler) createValidationRequestIfRequested(ctx context.Context, incident *v1alpha1.Incident,
	current *v1alpha1.RevalidationStatus) (stage.Execution[record], error) {
	var tests []string
	if current != nil {
		tests = current.Tests
	}

	request, err := r.validations.Create(ctx, incident, requests.Name(incident.Name), tests)
	if err != nil {
		return stage.Execution[record]{}, fmt.Errorf("failed to create the ValidationRequest of node %s: %w",
			incident.Name, err)
	}

	klog.FromContext(ctx).Info("Created ValidationRequest", "node", incident.Name, "request", request.Name,
		"tests", tests)

	return stage.Changed(record{Section: &v1alpha1.RevalidationStatus{
		Request:   request.Name,
		Tests:     tests,
		StartTime: new(request.CreationTimestamp),
	}, Condition: revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
		fmt.Sprintf("Waiting for the ValidationRequest %s to run %s on the node", request.Name,
			strings.Join(tests, ", ")))}), nil
}

// advanceRevalidation reads the ValidationRequest of a revalidation in progress, and returns its end. A request that
// is gone runs again: the stage creates it again with the same tests. The lifecycle-manager removes a deleted request
// from the validation session of the node instead. After a failure, the design document tries the next step of the
// recovery ladder, which the stages do not do yet.
func (r *Reconciler) advanceRevalidation(ctx context.Context, incident *v1alpha1.Incident,
	current *v1alpha1.RevalidationStatus) (stage.Execution[record], error) {
	state, message, err := r.validations.State(ctx, incident, current.Request)
	if err != nil {
		return stage.Execution[record]{}, err
	}

	var revalidated metav1.Condition

	switch state {
	case requests.StateInProgress:
		return stage.Execution[record]{}, nil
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

	return stage.Changed(record{Section: current, Condition: revalidated}), nil
}

// revalidatedCondition returns the condition Revalidated of the Incident.
func revalidatedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionRevalidated, status, reason, message)
}
