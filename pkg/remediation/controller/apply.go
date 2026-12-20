package controller

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/validationrequests"
)

// progress is where the first step of the recovery ladder of one target stands after a pass.
type progress struct {
	// step is the step of the pass that gave the progress: 1 to 3.
	step int
	// reason is reasonRunning while the step runs, then reasonSucceeded or reasonFailed.
	reason string
	// message says what a running step waits for, or why the step failed.
	message string
	// requeueAfter is the time until the end of the cool-down of a running step, or zero.
	requeueAfter time.Duration
}

// apply runs oldPlan while its work runs (true), then newPlan; with no newPlan it runs only oldPlan (true).
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRecords
func (r *Reconciler) apply(ctx context.Context, incident *v1alpha1.Incident, oldPlan,
	newPlan *v1alpha1.RemediationPlan) (metav1.Condition, bool, time.Duration, error) {
	if oldPlan != nil {
		condition, requeueAfter, err := r.runSteps(ctx, incident, oldPlan)
		if err != nil || newPlan == nil || condition.Reason == reasonRunning {
			return condition, true, requeueAfter, err
		}
	}

	condition, requeueAfter, err := r.runSteps(ctx, incident, newPlan)

	return condition, false, requeueAfter, err
}

// runSteps runs the first ladder step of each entity of plan, the node first, and gives Remediated.
func (r *Reconciler) runSteps(ctx context.Context, incident *v1alpha1.Incident,
	plan *v1alpha1.RemediationPlan) (metav1.Condition, time.Duration, error) {
	targets, err := r.targetsOf(ctx, incident, plan)
	if err != nil {
		return metav1.Condition{}, 0, err
	}

	progresses := make([]progress, 0, len(targets))
	nodeStepRuns := false

	for _, t := range targets {
		p, err := r.progressOf(ctx, incident, plan, t, nodeStepRuns)
		if err != nil {
			return metav1.Condition{}, 0, err
		}

		nodeStepRuns = nodeStepRuns || t.entity.Kind == v1alpha1.EntityKindNode && p.step == 1 &&
			p.reason == reasonRunning
		progresses = append(progresses, p)
	}

	condition, requeueAfter := step4Remediated(incident, plan, targets, progresses)

	return condition, requeueAfter, nil
}

// progressOf returns where t stands: a problem fails, and a new device step waits while the step on the node runs.
func (r *Reconciler) progressOf(ctx context.Context, incident *v1alpha1.Incident, plan *v1alpha1.RemediationPlan,
	t target, nodeStepRuns bool) (progress, error) {
	switch {
	case t.problem != "":
		return progress{step: 1, reason: reasonFailed, message: t.problem}, nil
	case t.request == nil && t.entity.Kind != v1alpha1.EntityKindNode && nodeStepRuns:
		return progress{step: 1, reason: reasonRunning, message: fmt.Sprintf(
			"Step 1: %s %s waits for the RemediationRequest of the node", t.entity.Kind, t.entity.Match)}, nil
	default:
		return r.runStep(ctx, incident, plan, t)
	}
}

// runStep runs steps 1 to 3 on t with plan for the first step of its ladder; a later step can use the same steps.
func (r *Reconciler) runStep(ctx context.Context, incident *v1alpha1.Incident, plan *v1alpha1.RemediationPlan,
	t target) (progress, error) {
	request, p, err := r.step1RemediationRequest(ctx, incident, plan, t)
	if err != nil || p.reason != reasonSucceeded {
		return p, err
	}

	if p := r.step2CoolDown(incident, t, request); p.reason != reasonSucceeded {
		return p, nil
	}

	return r.step3ValidationRequest(ctx, incident, plan, t)
}

// step1RemediationRequest is step 1: it creates the RemediationRequest of t, or follows it until it succeeds.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.createRequest
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRunning
func (r *Reconciler) step1RemediationRequest(ctx context.Context, incident *v1alpha1.Incident,
	plan *v1alpha1.RemediationPlan, t target) (*v1alpha1.RemediationRequest, progress, error) {
	request := t.request
	if request == nil {
		created, err := r.remediationRequests.Create(ctx, incident, t.name, t.entity, t.action,
			maps.Clone(plan.Parameters))
		if err != nil {
			return nil, progress{}, fmt.Errorf("failed to create the RemediationRequest %s of node %s: %w", t.name,
				incident.Name, err)
		}

		request = created
	}

	state, condition := remediationrequests.State(request)

	switch state {
	case remediationrequests.CRStateSucceeded:
		return request, progress{step: 1, reason: reasonSucceeded}, nil
	case remediationrequests.CRStateFailed, remediationrequests.CRStateRefused:
		return nil, progress{step: 1, reason: reasonFailed, message: endMessage(request.Name, state, condition)}, nil
	case remediationrequests.CRStateInProgress:
		fallthrough
	default:
		return nil, progress{step: 1, reason: reasonRunning,
			message: "Step 1: waiting for the RemediationRequest " + request.Name}, nil
	}
}

// step2CoolDown is step 2: it waits for the failure of t to resolve, at most the cool-down after the success.
func (r *Reconciler) step2CoolDown(incident *v1alpha1.Incident, t target,
	request *v1alpha1.RemediationRequest) progress {
	if !failureOpen(&incident.Spec, incident.Name, t.entity) {
		return progress{step: 2, reason: reasonSucceeded}
	}

	_, succeeded := remediationrequests.State(request)
	deadline := succeeded.LastTransitionTime.Add(r.coolDown)

	if now := r.clock.Now(); now.Before(deadline) {
		return progress{step: 2, reason: reasonRunning, requeueAfter: deadline.Sub(now), message: fmt.Sprintf(
			"Step 2: waiting up to %s for the failure of %s %s to resolve", r.coolDown, t.entity.Kind, t.entity.Match)}
	}

	return progress{step: 2, reason: reasonFailed, message: fmt.Sprintf("The failure of %s %s stayed open for the "+
		"cool-down of %s after the RemediationRequest %s", t.entity.Kind, t.entity.Match, r.coolDown, request.Name)}
}

// step3ValidationRequest is step 3: it creates or follows the ValidationRequest of t; with no test, t passes.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.createValidationRequestIfRequested
func (r *Reconciler) step3ValidationRequest(ctx context.Context, incident *v1alpha1.Incident,
	plan *v1alpha1.RemediationPlan, t target) (progress, error) {
	validation, err := r.validationRequests.Get(ctx, incident, t.validation)
	if err != nil {
		return progress{}, err
	}

	if validation == nil && len(plan.Tests) == 0 {
		return progress{step: 3, reason: reasonSucceeded}, nil
	}

	if validation == nil {
		created, err := r.validationRequests.Create(ctx, incident, t.validation,
			validationTarget(incident.Name, t.entity), plan.Tests)
		if err != nil {
			return progress{}, fmt.Errorf("failed to create the ValidationRequest %s of node %s: %w", t.validation,
				incident.Name, err)
		}

		validation = created
	}

	return validationProgress(validation)
}

// validationProgress returns where step 3 stands from the state of validation.
func validationProgress(validation *v1alpha1.ValidationRequest) (progress, error) {
	state, message, err := validationrequests.StateOf(validation)
	if err != nil {
		return progress{}, err
	}

	switch state {
	case validationrequests.StateSucceeded:
		return progress{step: 3, reason: reasonSucceeded}, nil
	case validationrequests.StateFailed:
		return progress{step: 3, reason: reasonFailed, message: message}, nil
	case validationrequests.StateInProgress:
		fallthrough
	default:
		return progress{step: 3, reason: reasonRunning,
			message: "Step 3: waiting for the ValidationRequest " + validation.Name}, nil
	}
}

// step4Remediated is step 4: Remediated is InProgress while a step runs, then Failed when one failed, else Succeeded.
func step4Remediated(incident *v1alpha1.Incident, plan *v1alpha1.RemediationPlan, targets []target,
	progresses []progress) (metav1.Condition, time.Duration) {
	running, failures, requeueAfter := summarize(progresses)

	switch {
	case running != "":
		return remediatedCondition(incident, reasonRunning, running), requeueAfter
	case len(failures) > 0:
		return remediatedCondition(incident, reasonFailed, strings.Join(failures, "; ")), 0
	case len(plan.Tests) == 0:
		return remediatedCondition(incident, reasonSucceeded, "Remediated with no test: "+entities(targets)), 0
	default:
		return remediatedCondition(incident, reasonSucceeded, "Remediated and validated: "+entities(targets)), 0
	}
}

// summarize returns the message of the first running step, the messages of the failed steps, and the first requeue.
func summarize(progresses []progress) (running string, failures []string, requeueAfter time.Duration) {
	for _, p := range progresses {
		switch p.reason {
		case reasonRunning:
			running = cmp.Or(running, p.message)
			if p.requeueAfter > 0 && (requeueAfter == 0 || p.requeueAfter < requeueAfter) {
				requeueAfter = p.requeueAfter
			}
		case reasonFailed:
			failures = append(failures, p.message)
		}
	}

	return running, failures, requeueAfter
}

// endMessage describes a RemediationRequest named name that ended with no success, with the message of its plugin.
func endMessage(name string, state remediationrequests.CRState, condition *metav1.Condition) string {
	detail := ""
	if condition != nil {
		detail = ": " + cmp.Or(condition.Message, condition.Reason)
	}

	if state == remediationrequests.CRStateRefused {
		return fmt.Sprintf("The RemediationRequest %s was refused%s", name, detail)
	}

	return fmt.Sprintf("The RemediationRequest %s failed%s", name, detail)
}
