package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller/steps"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// move is what apply does with the old steps, the steps of the stored plan, before the new steps.
type move int

// The moves of apply.
const (
	// moveNone runs the new steps after each active old step that they lack: no stored plan, or the same type.
	moveNone move = iota
	// moveCancel cancels the old steps first, and waits for each active one that the new steps do not have: a higher type.
	moveCancel
	// moveFinish finishes the old steps first: a lower type, or no new plan.
	moveFinish
	// moveFollow follows the active old steps, and starts no step: no new plan, and an open entry of a higher type.
	moveFollow
)

// moveOf returns the move from oldPlan to newPlan, from their types and from the open entry of spec.
func moveOf(oldPlan, newPlan *incidentv1alpha1.RemediationPlan, spec *incidentv1alpha1.IncidentSpec) move {
	switch {
	case oldPlan == nil:
		return moveNone
	case newPlan == nil && higherEntryOpen(spec, oldPlan.Type):
		return moveFollow
	case newPlan == nil || stage.TypeRank(newPlan.Type) < stage.TypeRank(oldPlan.Type):
		return moveFinish
	case stage.TypeRank(newPlan.Type) > stage.TypeRank(oldPlan.Type):
		return moveCancel
	default:
		return moveNone
	}
}

// higherEntryOpen reports whether the selected entry of spec is open and of a higher type than entryType.
func higherEntryOpen(spec *incidentv1alpha1.IncidentSpec, entryType incidentv1alpha1.IncidentType) bool {
	entry := stage.SelectedEntry(spec)

	return entry != nil && stage.TypeRank(entry.Type) > stage.TypeRank(entryType)
}

// apply handles the old steps by moveOf, then runs the new steps; true: the pass stays on the old plan.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRecords
func (r *Reconciler) apply(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	newPlan *incidentv1alpha1.RemediationPlan,
) (metav1.Condition, []incidentv1alpha1.StageRequest, bool, time.Duration, error) {
	oldPlan, _ := storedPlan(incident)

	switch moveOf(oldPlan, newPlan, &incident.Spec) {
	case moveFollow:
		condition, err := r.follow(ctx, incident, oldPlan)

		return condition, nil, true, 0, err
	case moveCancel, moveNone:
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
	}

	condition, requests, requeueAfter, err := r.pursue(ctx, incident, newPlan)
	if err != nil {
		return metav1.Condition{}, nil, false, 0, fmt.Errorf("failed to run the new steps: %w", err)
	}

	return condition, requests, false, requeueAfter, nil
}

// follow returns Remediated that waits for an active old step, or for the stages before the entry of a higher type.
func (r *Reconciler) follow(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	oldPlan *incidentv1alpha1.RemediationPlan,
) (metav1.Condition, error) {
	condition, canStop, err := r.cancelLadders(ctx, incident, oldPlan, nil)
	if err != nil {
		return metav1.Condition{}, fmt.Errorf("failed to follow the old steps: %w", err)
	}

	if !canStop {
		return condition, nil
	}

	return remediatedCondition(incident, reasonRunning, "Waiting for the stages before the remediation of the entry "+
		"of a higher type"), nil
}

// cancelLadders reports whether each old step whose request the steps of newPlan lack can stop, else Remediated.
func (r *Reconciler) cancelLadders(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	oldPlan *incidentv1alpha1.RemediationPlan,
	newPlan *incidentv1alpha1.RemediationPlan,
) (metav1.Condition, bool, error) {
	newRequests := r.requestNames(incident, newPlan)

	for _, oldLadder := range r.calculateLadders(incident, oldPlan) {
		for _, step := range oldLadder.steps {
			if newRequests.Has(requestOf(step)) {
				continue
			}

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

// requestNames returns the names of the requests of the Remediate and Validate steps of plan, or none for no plan.
func (r *Reconciler) requestNames(
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.RemediationPlan,
) sets.Set[string] {
	names := sets.New[string]()

	for _, planned := range r.calculateLadders(incident, plan) {
		for _, step := range planned.steps {
			if name := requestOf(step); name != "" {
				names.Insert(name)
			}
		}
	}

	return names
}

// requestOf returns the name of the request of a Remediate or a Validate, or "" for a step with no request of its own.
func requestOf(step steps.Step) string {
	switch step := step.(type) {
	case *steps.Remediate:
		return step.Name
	case *steps.Validate:
		return step.Name
	}

	return ""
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
		}

		if held, holding := holds(step, result, last, failedValidation); holding {
			return held, false, nil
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

// holds returns the failure that an Escalate with nothing to do keeps: a failed test, or a failed step before it.
func holds(step steps.Step, result, last, failedValidation steps.Result) (steps.Result, bool) {
	escalate, isEscalate := step.(*steps.Escalate)

	nothingToDo := isEscalate && result.State == steps.Succeeded && len(escalate.ImpactTests) == 0

	switch {
	case !nothingToDo:
		return steps.Result{}, false
	case failedValidation.State == steps.Failed:
		return failedValidation, true
	case last.State == steps.Failed && !escalate.Escalated():
		return last, true
	}

	return steps.Result{}, false
}
