package controller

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

// decideRevalidation is step 2: it keeps an ended revalidation, follows a request, or decides with the rule.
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

// remediationDone reports whether the condition Remediated has the reason Succeeded, Skipped or Failed.
func remediationDone(incident *v1alpha1.Incident) bool {
	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) {
	case v1alpha1.ReasonSucceeded, v1alpha1.ReasonSkipped, v1alpha1.ReasonFailed:
		return true
	default:
		return false
	}
}

// execute is step 4: it creates the request of a decision to create and returns InProgress, else the condition of d.
func (r *Reconciler) execute(ctx context.Context, incident *v1alpha1.Incident,
	d decision) (metav1.Condition, time.Duration, error) {
	if !d.create {
		return d.condition, 0, nil
	}

	return r.createValidationRequestIfRequested(ctx, incident, d.revalidation)
}

// createValidationRequestIfRequested creates the ValidationRequest of the decision, and returns InProgress.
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

// decideRequest follows the ValidationRequest of a revalidation in progress until the request ends.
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
