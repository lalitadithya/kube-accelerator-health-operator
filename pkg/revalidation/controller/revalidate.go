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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// decideRevalidation is step 2. Step 1 lets it decide only after the resolution of the failures, when the
// remediation is done for the generation. A revalidation that ended keeps its condition, which gets the new
// generation: the stages run only the first step of the recovery ladder yet. A revalidation in progress follows its
// ValidationRequest (see decideRequest).
//
// Else the rule that decides on all the failures of the spec gives the policy. When no rule with a revalidation
// section matches, or the rule turns the revalidation off, the stage writes nothing: the node is not released. With a
// rule that turns it on, the condition Remediated decides:
//   - Succeeded: the node gets the tests of the rule, in one ValidationRequest that the next pass creates. A rule that
//     names no test passes the node at once: Succeeded, with no request.
//   - Skipped: Skipped. A validation follows only a remediation that succeeded.
//   - Failed: Failed. The node gets no validation, and the quarantine holds it.
//
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.triggerValidationOnUnquarantine
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.FetchValidationTestsFromQuarantineSession
func (r *Reconciler) decideRevalidation(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	current := incident.Status.Revalidation
	condition := stage.CurrentCondition(incident, v1alpha1.ConditionRevalidated)

	switch {
	case condition.Type != "" && condition.Reason != v1alpha1.ReasonInProgress:
		return decision{revalidation: current, condition: condition}, nil
	case current != nil && current.Request != "":
		return r.decideRequest(ctx, incident, current)
	}

	rule, on, err := r.decideRule(ctx, incident)
	if err != nil || !on {
		return decision{}, err
	}

	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) {
	case v1alpha1.ReasonSkipped:
		return decision{condition: revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonSkipped,
			"The failures of the node were resolved before their repair: the node gets no validation")}, nil
	case v1alpha1.ReasonFailed:
		return decision{condition: revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"The remediation of the node failed: it gets no validation, and the quarantine holds it")}, nil
	}

	revalidation := &v1alpha1.RevalidationStatus{RuleSet: rule.Name, Tests: testNames(rule),
		ObservedGeneration: incident.Generation}
	if len(revalidation.Tests) == 0 {
		message := "The rule " + rule.Name + " names no test: the node passes with no validation"

		return decision{revalidation: revalidation, condition: revalidatedCondition(incident, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded, message)}, nil
	}

	revalidation.Request = stage.RequestName(incident.Name)
	revalidation.StartTime = new(metav1.Now())

	return decision{revalidation: revalidation, condition: running(incident, revalidation)}, nil
}

// remediationDone reports whether the remediation of the node is done for the generation: the condition Remediated is
// Succeeded, Skipped or Failed. Step 1 checks that the condition has the generation of the Incident.
func remediationDone(incident *v1alpha1.Incident) bool {
	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) {
	case v1alpha1.ReasonSucceeded, v1alpha1.ReasonSkipped, v1alpha1.ReasonFailed:
		return true
	default:
		return false
	}
}

// execute is step 4. It applies the decision as it is. A decision to create creates the ValidationRequest of the
// revalidation in progress, and returns InProgress. A decision that creates nothing returns its condition.
func (r *Reconciler) execute(ctx context.Context, incident *v1alpha1.Incident,
	d decision) (metav1.Condition, time.Duration, error) {
	if !d.create {
		return d.condition, 0, nil
	}

	return r.createValidationRequestIfRequested(ctx, incident, d.revalidation)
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

	return running(incident, decision), 0, nil
}

// running returns the condition Revalidated InProgress of the ValidationRequest of revalidation.
func running(incident *v1alpha1.Incident, revalidation *v1alpha1.RevalidationStatus) metav1.Condition {
	return revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
		fmt.Sprintf("Waiting for the ValidationRequest %s to run %s on the node", revalidation.Request,
			strings.Join(revalidation.Tests, ", ")))
}

// decideRequest reads the ValidationRequest of a revalidation in progress, and returns the decision with its condition:
// InProgress while the request runs, then its end. A request that is gone runs again: step 4 creates it again with
// the same tests. The lifecycle-manager removes a deleted request from the validation session of the node instead.
// After a failure, the design document tries the next step of the recovery ladder, which the stages do not do yet.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRunning
func (r *Reconciler) decideRequest(ctx context.Context, incident *v1alpha1.Incident,
	current *v1alpha1.RevalidationStatus) (decision, error) {
	state, message, err := r.validations.State(ctx, incident, current.Request)
	if err != nil {
		return decision{}, err
	}

	var revalidated metav1.Condition

	switch state {
	case requests.StateInProgress:
		return decision{revalidation: current, condition: running(incident, current)}, nil
	case requests.StateNotFound:
		klog.FromContext(ctx).Info("The ValidationRequest of the revalidation in progress is gone: the stage "+
			"creates it again", "node", incident.Name, "request", current.Request)

		return decision{revalidation: current, create: true}, nil
	case requests.StateSucceeded:
		revalidated = revalidatedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			fmt.Sprintf("The node passed %s in the ValidationRequest %s", strings.Join(current.Tests, ", "),
				current.Request))
	case requests.StateFailed:
		revalidated = revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed, message)
	}

	klog.FromContext(ctx).V(2).Info("The ValidationRequest of a revalidation ended", "node", incident.Name,
		"request", current.Request, "requestState", state, "reason", revalidated.Reason)

	return decision{revalidation: current, condition: revalidated}, nil
}

// revalidatedCondition returns the condition Revalidated of the Incident.
func revalidatedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionRevalidated, status, reason, message)
}
