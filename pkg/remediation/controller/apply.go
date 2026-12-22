package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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
func moveOf(oldPlan, newPlan *v1alpha1.RemediationPlan) move {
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
func (r *Reconciler) apply(ctx context.Context, incident *v1alpha1.Incident,
	newPlan *v1alpha1.RemediationPlan) (metav1.Condition, []v1alpha1.StageRequest, bool, time.Duration, error) {
	oldPlan, _ := storedPlan(incident)

	switch moveOf(oldPlan, newPlan) {
	case moveCancel:
		condition, canStop, err := r.cancelSteps(ctx, incident, oldPlan, newPlan)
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

// cancelSteps reports whether the old ladders that newPlan does not have can stop, else Remediated that waits.
func (r *Reconciler) cancelSteps(ctx context.Context, incident *v1alpha1.Incident, oldPlan,
	newPlan *v1alpha1.RemediationPlan) (metav1.Condition, bool, error) {
	for _, old := range r.calculateSteps(incident, oldPlan) {
		if slices.ContainsFunc(newPlan.Targets, func(planned v1alpha1.RemediationTarget) bool {
			return planned.Entity == old.entity
		}) {
			continue
		}

		for _, step := range old.steps {
			canStop, err := step.Cancel(ctx)
			if err != nil {
				return metav1.Condition{}, false, fmt.Errorf("failed to cancel a step of %s %s: %w", old.entity.Kind,
					old.entity.Match, err)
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
func (r *Reconciler) pursue(ctx context.Context, incident *v1alpha1.Incident,
	plan *v1alpha1.RemediationPlan) (metav1.Condition, []v1alpha1.StageRequest, time.Duration, error) {
	ladders := r.calculateSteps(incident, plan)
	if len(ladders) == 0 {
		return remediatedCondition(incident, reasonFailed, "The failure of the plan names no impacted entity"),
			nil, 0, nil
	}

	for _, current := range ladders {
		at, err := isActive(ctx, current.steps)
		if err != nil {
			return metav1.Condition{}, nil, 0, fmt.Errorf("failed to find the active step of %s %s: %w",
				current.entity.Kind, current.entity.Match, err)
		}

		if at < 0 {
			continue
		}

		condition, requests, requeueAfter, err := runSteps(ctx, incident, []ladder{current}, at)
		if err != nil {
			return metav1.Condition{}, nil, 0, fmt.Errorf("failed to run the active ladder: %w", err)
		}

		if condition.Reason == reasonRunning {
			return condition, requests, requeueAfter, nil
		}

		break
	}

	condition, requests, requeueAfter, err := runSteps(ctx, incident, ladders, 0)
	if err != nil {
		return metav1.Condition{}, nil, 0, fmt.Errorf("failed to run the ladders: %w", err)
	}

	return condition, requests, requeueAfter, nil
}

// isActive returns the index of the active step of a ladder, or -1 when no step of the ladder is active.
func isActive(ctx context.Context, array []steps.Step) (int, error) {
	for at, step := range array {
		active, err := step.IsActive(ctx)
		if err != nil {
			return -1, fmt.Errorf("failed to check a step: %w", err)
		}

		if active {
			return at, nil
		}
	}

	return -1, nil
}

// runSteps walks the ladders in order from the step startAt, up to a running ladder, and gives Remediated.
func runSteps(ctx context.Context, incident *v1alpha1.Incident, ladders []ladder,
	startAt int) (metav1.Condition, []v1alpha1.StageRequest, time.Duration, error) {
	var (
		failures []string
		entities []v1alpha1.EntitySelector
	)

	for _, current := range ladders {
		result, err := walk(ctx, current.steps[startAt:])
		if err != nil {
			return metav1.Condition{}, nil, 0, fmt.Errorf("failed to remediate %s %s: %w", current.entity.Kind,
				current.entity.Match, err)
		}

		switch result.State {
		case steps.Running:
			return remediatedCondition(incident, reasonRunning, result.Message), result.Requests,
				result.RequeueAfter, nil
		case steps.Failed:
			failures = append(failures, result.Message)
		case steps.Succeeded:
		}

		entities = append(entities, current.entity)
	}

	switch {
	case len(failures) > 0:
		return remediatedCondition(incident, reasonFailed, strings.Join(failures, "; ")), nil, 0, nil
	case !tested(ladders):
		return remediatedCondition(incident, reasonSucceeded, "Remediated with no test: "+
			stage.DeviceNames(entities)), nil, 0, nil
	default:
		return remediatedCondition(incident, reasonSucceeded, "Remediated and validated: "+
			stage.DeviceNames(entities)), nil, 0, nil
	}
}

// walk runs a ladder from its first step: a success goes on, a failure to the next rung, a passed Validate ends it.
func walk(ctx context.Context, array []steps.Step) (steps.Result, error) {
	var last steps.Result

	for _, step := range array {
		if last.State == steps.Failed && !startsRung(step) {
			continue
		}

		result, err := step.Execute(ctx)
		if err != nil {
			return steps.Result{}, fmt.Errorf("failed to run a step: %w", err)
		}

		_, isValidate := step.(*steps.Validate)
		if result.State == steps.Running || result.State == steps.Succeeded && isValidate {
			return result, nil
		}

		last = result
	}

	return last, nil
}

// startsRung reports whether step is the first step of a rung: a Remediate, an Escalate, or a Fail.
func startsRung(step steps.Step) bool {
	switch step.(type) {
	case *steps.Remediate, *steps.Escalate, *steps.Fail:
		return true
	default:
		return false
	}
}

// tested reports whether a ladder has a Validate with tests, for the message of a success.
func tested(ladders []ladder) bool {
	for _, current := range ladders {
		for _, step := range current.steps {
			if validate, ok := step.(*steps.Validate); ok && len(validate.Tests) > 0 {
				return true
			}
		}
	}

	return false
}
