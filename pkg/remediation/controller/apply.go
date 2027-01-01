package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller/steps"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// finishesFirst reports whether the old steps end first: a lower type, or no new plan and no unresolved higher entry.
func finishesFirst(oldPlan, newPlan *incidentv1alpha1.RemediationPlan, spec *incidentv1alpha1.IncidentSpec) bool {
	switch {
	case oldPlan == nil:
		return false
	case newPlan == nil:
		return !higherEntryUnresolved(spec, oldPlan.Type)
	default:
		return stage.TypeRank(newPlan.Type) < stage.TypeRank(oldPlan.Type)
	}
}

// higherEntryUnresolved reports whether the selected entry of spec is unresolved and of a higher type than entryType.
func higherEntryUnresolved(spec *incidentv1alpha1.IncidentSpec, entryType incidentv1alpha1.IncidentType) bool {
	entry := stage.SelectedEntry(spec)

	return entry != nil && stage.TypeRank(entry.Type) > stage.TypeRank(entryType)
}

// apply finishes or cancels the old steps, records a new plan, or runs the stored plan; true: the old plan stays.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRecords
func (r *Reconciler) apply(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	newPlan *incidentv1alpha1.RemediationPlan,
) (metav1.Condition, []incidentv1alpha1.StageRequest, bool, time.Duration, error) {
	oldPlan := storedPlan(incident)

	if finishesFirst(oldPlan, newPlan, &incident.Spec) {
		condition, requests, requeueAfter, err := r.pursue(ctx, incident, oldPlan)
		if err != nil {
			return metav1.Condition{}, nil, true, 0, fmt.Errorf("failed to run the old steps: %w", err)
		}

		oldStepsRun := newPlan == nil || condition.Reason != incidentv1alpha1.ReasonSucceeded
		if oldStepsRun {
			return condition, requests, true, requeueAfter, nil
		}
	} else {
		condition, canStop, err := r.cancelLadders(ctx, incident, oldPlan, newPlan)
		if err != nil {
			return metav1.Condition{}, nil, true, 0, fmt.Errorf("failed to cancel the old steps: %w", err)
		}

		switch {
		case !canStop:
			return condition, nil, true, 0, nil
		case newPlan == nil:
			return incidentv1alpha1.StageCondition(
				incident,
				conditionType,
				incidentv1alpha1.ReasonInProgress,
				"Waiting for the stages before the remediation of the entry of a higher type",
			), nil, true, 0, nil
		}
	}

	if !apiequality.Semantic.DeepEqual(newPlan, oldPlan) {
		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonStarted,
			"Recorded the plan: its first request starts at the next reconcile",
		), nil, false, 0, nil
	}

	condition, requests, requeueAfter, err := r.pursue(ctx, incident, newPlan)
	if err != nil {
		return metav1.Condition{}, nil, false, 0, fmt.Errorf("failed to run the new steps: %w", err)
	}

	return condition, requests, false, requeueAfter, nil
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
				return incidentv1alpha1.StageCondition(
					incident,
					conditionType,
					incidentv1alpha1.ReasonInProgress,
					"Waiting for the RemediationRequest "+step.Name+" of the old steps to end",
				), false, nil
			case *steps.Validate:
				return incidentv1alpha1.StageCondition(
					incident,
					conditionType,
					incidentv1alpha1.ReasonInProgress,
					"Waiting for the ValidationRequest "+step.Name+" of the old steps to end",
				), false, nil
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

// pursue runs the ladder of plan with a running step from that step, else each ladder of plan in order from the first.
func (r *Reconciler) pursue(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.RemediationPlan,
) (metav1.Condition, []incidentv1alpha1.StageRequest, time.Duration, error) {
	ladders := r.calculateLadders(incident, plan)

	for _, current := range ladders {
		runningSteps, err := fromRunningStep(ctx, current.steps)
		if err != nil {
			return metav1.Condition{}, nil, 0, fmt.Errorf(
				"failed to find the running step of %s %s: %w",
				current.entity.Kind,
				current.entity.Match,
				err,
			)
		}

		if len(runningSteps) == 0 {
			continue
		}

		running := ladder{entity: current.entity, steps: runningSteps}

		condition, requests, requeueAfter, err := runLadders(ctx, incident, []ladder{running})
		if err != nil {
			return metav1.Condition{}, nil, 0, fmt.Errorf("failed to run the running ladder: %w", err)
		}

		if condition.Reason == incidentv1alpha1.ReasonInProgress {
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

// fromRunningStep returns the steps of a ladder from its running step on, or nil when no step of the ladder runs.
func fromRunningStep(ctx context.Context, ladderSteps []steps.Step) ([]steps.Step, error) {
	for at, step := range ladderSteps {
		running, err := step.IsRunning(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to check a step: %w", err)
		}

		if running {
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
			return incidentv1alpha1.StageCondition(
					incident,
					conditionType,
					incidentv1alpha1.ReasonInProgress,
					result.Message,
				), result.Requests,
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
		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonFailed,
			strings.Join(failedMessages, "; "),
		), nil, 0, nil
	case len(validated) == 0:
		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonSucceeded,
			"Remediated with no test: "+stage.DeviceNames(untested),
		), nil, 0, nil
	case len(untested) == 0:
		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonSucceeded,
			"Remediated and validated: "+stage.DeviceNames(validated),
		), nil, 0, nil
	}

	return incidentv1alpha1.StageCondition(
		incident,
		conditionType,
		incidentv1alpha1.ReasonSucceeded,
		"Remediated and validated: "+stage.DeviceNames(validated)+"; remediated with no test: "+stage.DeviceNames(untested),
	), nil, 0, nil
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
