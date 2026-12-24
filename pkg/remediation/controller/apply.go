package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller/steps"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// move is what apply does with the old steps, the steps of the stored plan, before the new steps.
type move int

// The moves of apply.
const (
	// moveNone runs the new steps: no stored plan, or a new plan of the same type, whose steps include the old ones.
	moveNone move = iota
	// moveCancel cancels the old steps first: a higher type.
	moveCancel
	// moveFinish finishes the old steps first: a lower type, or no new plan.
	moveFinish
)

// moveOf returns the move from oldPlan to newPlan, from their types.
func moveOf(oldPlan, newPlan *incidentv1alpha1.RemediationPlan) move {
	switch {
	case oldPlan == nil:
		return moveNone
	case newPlan == nil || stage.TypeRank(newPlan.Type) < stage.TypeRank(oldPlan.Type):
		return moveFinish
	case stage.TypeRank(newPlan.Type) > stage.TypeRank(oldPlan.Type):
		return moveCancel
	default:
		return moveNone
	}
}

// apply cancels or finishes the old steps by moveOf, then runs the new steps; true: the pass stays on the old plan.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRecords
func (r *Reconciler) apply(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	newPlan *incidentv1alpha1.RemediationPlan,
) (metav1.Condition, []incidentv1alpha1.StageRequest, bool, time.Duration, error) {
	oldPlan, _ := storedPlan(incident)

	switch moveOf(oldPlan, newPlan) {
	case moveCancel:
		condition, canStop, err := r.cancelLadders(ctx, incident, oldPlan, newPlan)
		if err != nil {
			return metav1.Condition{}, nil, true, 0, fmt.Errorf("failed to cancel the old steps: %w", err)
		}

		if !canStop {
			return condition, nil, true, 0, nil
		}
	case moveFinish:
		condition, requests, requeueAfter, err := r.pursue(ctx, incident, oldPlan)
		if err != nil {
			return metav1.Condition{}, nil, true, 0, fmt.Errorf("failed to run the old steps: %w", err)
		}

		if newPlan == nil || condition.Reason != reasonSucceeded {
			return condition, requests, true, requeueAfter, nil
		}
	case moveNone:
	}

	condition, requests, requeueAfter, err := r.pursue(ctx, incident, newPlan)
	if err != nil {
		return metav1.Condition{}, nil, false, 0, fmt.Errorf("failed to run the new steps: %w", err)
	}

	return condition, requests, false, requeueAfter, nil
}

// cancelLadders reports whether the old ladders that newPlan does not have can stop, else Remediated that waits.
func (r *Reconciler) cancelLadders(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	oldPlan *incidentv1alpha1.RemediationPlan,
	newPlan *incidentv1alpha1.RemediationPlan,
) (metav1.Condition, bool, error) {
	for _, oldLadder := range r.calculateLadders(incident, oldPlan) {
		inNewPlan := slices.ContainsFunc(newPlan.Targets, func(planned incidentv1alpha1.RemediationTarget) bool {
			return planned.Entity == oldLadder.entity
		})
		if inNewPlan {
			continue
		}

		for _, step := range oldLadder.steps {
			canStop, err := step.Cancel(ctx)
			if err != nil {
				return metav1.Condition{}, false, fmt.Errorf(
					"failed to cancel a step of %s %s: %w",
					oldLadder.entity.Kind,
					oldLadder.entity.Match,
					err,
				)
			}

			if canStop {
				continue
			}

			switch step := step.(type) {
			case *steps.Remediate:
				return remediatedCondition(incident, reasonRunning, "Waiting for the RemediationRequest "+step.Name+
					" of the old steps to end"), false, nil
			case *steps.Validate:
				return remediatedCondition(incident, reasonRunning, "Waiting for the ValidationRequest "+step.Name+
					" of the old steps to end"), false, nil
			}
		}
	}

	return metav1.Condition{}, true, nil
}

// pursue runs the ladder of plan with an active step from that step, else each ladder of plan in order from the first.
func (r *Reconciler) pursue(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.RemediationPlan,
) (metav1.Condition, []incidentv1alpha1.StageRequest, time.Duration, error) {
	ladders := r.calculateLadders(incident, plan)
	if len(ladders) == 0 {
		return remediatedCondition(incident, reasonFailed, "The entry of the plan names no impacted entity"),
			nil, 0, nil
	}

	for _, current := range ladders {
		activeSteps, err := fromActiveStep(ctx, current.steps)
		if err != nil {
			return metav1.Condition{}, nil, 0, fmt.Errorf(
				"failed to find the active step of %s %s: %w",
				current.entity.Kind,
				current.entity.Match,
				err,
			)
		}

		if len(activeSteps) == 0 {
			continue
		}

		active := ladder{entity: current.entity, steps: activeSteps}

		condition, requests, requeueAfter, err := runLadders(ctx, incident, []ladder{active})
		if err != nil {
			return metav1.Condition{}, nil, 0, fmt.Errorf("failed to run the active ladder: %w", err)
		}

		if condition.Reason == reasonRunning {
			return condition, requests, requeueAfter, nil
		}

		break
	}

	condition, requests, requeueAfter, err := runLadders(ctx, incident, ladders)
	if err != nil {
		return metav1.Condition{}, nil, 0, fmt.Errorf("failed to run the ladders: %w", err)
	}

	return condition, requests, requeueAfter, nil
}

// fromActiveStep returns the steps of a ladder from its active step on, or nil when no step of the ladder is active.
func fromActiveStep(ctx context.Context, ladderSteps []steps.Step) ([]steps.Step, error) {
	for at, step := range ladderSteps {
		active, err := step.IsActive(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to check a step: %w", err)
		}

		if active {
			return ladderSteps[at:], nil
		}
	}

	return nil, nil
}

// runLadders walks the ladders in order, up to a running ladder, and gives Remediated.
func runLadders(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	ladders []ladder,
) (metav1.Condition, []incidentv1alpha1.StageRequest, time.Duration, error) {
	var (
		failedMessages      []string
		validated, untested []incidentv1alpha1.EntitySelector
	)

	for _, current := range ladders {
		result, tested, err := walk(ctx, current.steps)
		if err != nil {
			return metav1.Condition{}, nil, 0, fmt.Errorf(
				"failed to remediate %s %s: %w",
				current.entity.Kind,
				current.entity.Match,
				err,
			)
		}

		switch {
		case result.State == steps.Running:
			return remediatedCondition(incident, reasonRunning, result.Message), result.Requests,
				result.RequeueAfter, nil
		case result.State == steps.Failed:
			failedMessages = append(failedMessages, result.Message)
		case tested:
			validated = append(validated, current.entity)
		default:
			untested = append(untested, current.entity)
		}
	}

	switch {
	case len(failedMessages) > 0:
		return remediatedCondition(incident, reasonFailed, strings.Join(failedMessages, "; ")), nil, 0, nil
	case len(validated) == 0:
		return remediatedCondition(incident, reasonSucceeded, "Remediated with no test: "+
			stage.DeviceNames(untested)), nil, 0, nil
	case len(untested) == 0:
		return remediatedCondition(incident, reasonSucceeded, "Remediated and validated: "+
			stage.DeviceNames(validated)), nil, 0, nil
	}

	return remediatedCondition(incident, reasonSucceeded, "Remediated and validated: "+stage.DeviceNames(validated)+
		"; remediated with no test: "+stage.DeviceNames(untested)), nil, 0, nil
}

// walk runs a ladder from its first step, and reports whether the ladder ends at a passed Validate with tests.
func walk(ctx context.Context, ladderSteps []steps.Step) (steps.Result, bool, error) {
	var last, failedValidation steps.Result

	for _, step := range ladderSteps {
		if skips(last, step) {
			continue
		}

		result, err := step.Execute(ctx)
		if err != nil {
			return steps.Result{}, false, fmt.Errorf("failed to run a step: %w", err)
		}

		validate, isValidate := step.(*steps.Validate)

		switch {
		case result.State == steps.Running:
			return result, false, nil
		case isValidate && result.State == steps.Succeeded:
			return result, len(validate.Tests) > 0, nil
		case isValidate && len(validate.Tests) > 0:
			failedValidation = result
		case holds(step, result, failedValidation):
			return failedValidation, false, nil
		}

		last = result
	}

	return last, false, nil
}

// skips reports whether the walk skips step after the result last: a failure skips the steps up to the next Remediate.
func skips(last steps.Result, step steps.Step) bool {
	switch step.(type) {
	case *steps.Remediate, *steps.Escalate, *steps.Fail:
		return false
	default:
		return last.State == steps.Failed
	}
}

// holds reports whether step is an Escalate with no open impact after a failed validation, and with no ImpactTests.
func holds(step steps.Step, result, failedValidation steps.Result) bool {
	escalate, ok := step.(*steps.Escalate)

	return ok && result.State == steps.Succeeded && failedValidation.State == steps.Failed &&
		len(escalate.ImpactTests) == 0
}
