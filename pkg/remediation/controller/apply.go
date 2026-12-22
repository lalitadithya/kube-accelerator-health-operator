package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/validationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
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

// move is the move of the remediation from the stored plan to a new plan.
type move int

// The moves of the remediation from the stored plan to a new plan.
const (
	// moveNone runs the new plan: no stored plan, or a new plan of the same type with the same targets.
	moveNone move = iota
	// moveFinish runs the stored plan to its end first: a lower type, or no new plan.
	moveFinish
	// moveReplace deletes the requests of the stored plan: a higher type, or new targets or actions of the same type.
	moveReplace
)

// moveOf returns the move from oldPlan to newPlan, from their types and their targets.
func moveOf(oldPlan, newPlan *v1alpha1.RemediationPlan) move {
	switch {
	case oldPlan == nil:
		return moveNone
	case newPlan == nil || stage.TypeRank(newPlan.Type) < stage.TypeRank(oldPlan.Type):
		return moveFinish
	case stage.TypeRank(newPlan.Type) > stage.TypeRank(oldPlan.Type) ||
		!equality.Semantic.DeepEqual(oldPlan.Targets, newPlan.Targets):
		return moveReplace
	default:
		return moveNone
	}
}

// apply moves from the stored plan to newPlan by moveOf; true: the pass stays on the stored plan to finish or undo it.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRecords
func (r *Reconciler) apply(ctx context.Context, incident *v1alpha1.Incident,
	newPlan *v1alpha1.RemediationPlan) (metav1.Condition, bool, time.Duration, error) {
	oldPlan, _ := storedPlan(incident)

	switch moveOf(oldPlan, newPlan) {
	case moveFinish:
		condition, stay, requeueAfter, err := r.endStored(ctx, incident, newPlan)
		if err != nil {
			return metav1.Condition{}, true, 0, fmt.Errorf("failed to end the stored plan: %w", err)
		}

		if stay {
			return condition, true, requeueAfter, nil
		}
	case moveReplace:
		condition, wait, err := r.undoStored(ctx, incident, newPlan, reasonRunning)
		if err != nil {
			return metav1.Condition{}, true, 0, fmt.Errorf("failed to replace the stored plan: %w", err)
		}

		if wait {
			return condition, true, 0, nil
		}
	case moveNone:
	}

	condition, requeueAfter, err := r.runSteps(ctx, incident, newPlan)
	if err != nil {
		return metav1.Condition{}, false, 0, fmt.Errorf("failed to run the new plan: %w", err)
	}

	return condition, false, requeueAfter, nil
}

// endStored runs the stored plan of a lower type to Succeeded, and then undoes it; true while the pass stays on it.
func (r *Reconciler) endStored(ctx context.Context, incident *v1alpha1.Incident,
	newPlan *v1alpha1.RemediationPlan) (metav1.Condition, bool, time.Duration, error) {
	condition := stage.CurrentCondition(incident, conditionType)

	var requeueAfter time.Duration

	if condition.Reason != reasonSucceeded {
		oldPlan, _ := storedPlan(incident)

		var err error
		if condition, requeueAfter, err = r.runSteps(ctx, incident, oldPlan); err != nil {
			return metav1.Condition{}, true, 0, fmt.Errorf("failed to run the stored plan: %w", err)
		}
	}

	if newPlan == nil || condition.Reason != reasonSucceeded {
		return condition, true, requeueAfter, nil
	}

	condition, wait, err := r.undoStored(ctx, incident, newPlan, reasonSucceeded)
	if err != nil {
		return metav1.Condition{}, true, 0, fmt.Errorf("failed to undo the stored plan: %w", err)
	}

	return condition, wait, 0, nil
}

// undoStored deletes the requests of the stored plan; true while the move waits for one, with a condition of reason.
func (r *Reconciler) undoStored(ctx context.Context, incident *v1alpha1.Incident, newPlan *v1alpha1.RemediationPlan,
	reason string) (metav1.Condition, bool, error) {
	oldPlan, _ := storedPlan(incident)

	var remaining []string

	for i := range oldPlan.Targets {
		t := newTarget(v1alpha1.NodeName(&incident.Spec), &oldPlan.Targets[i])
		if t.problem != "" || slices.Contains(remaining, t.name) {
			continue
		}

		cached, err := r.deleteNamed(ctx, incident, t.name)
		if err != nil {
			return metav1.Condition{}, true, fmt.Errorf("failed to delete the requests %s of the stored plan: %w",
				t.name, err)
		}

		if cached {
			remaining = append(remaining, t.name)
		}
	}

	if !waitsFor(remaining, newPlan, incident) {
		return metav1.Condition{}, false, nil
	}

	return remediatedCondition(incident, reason, "Waiting for the requests of the old plan to go: "+
		strings.Join(remaining, ", ")), true, nil
}

// waitsFor reports whether a move waits for the names that the cache has: a restart for all, another type for a reuse.
func waitsFor(remaining []string, newPlan *v1alpha1.RemediationPlan, incident *v1alpha1.Incident) bool {
	if oldPlan, _ := storedPlan(incident); stage.TypeRank(newPlan.Type) == stage.TypeRank(oldPlan.Type) {
		return len(remaining) > 0
	}

	return slices.ContainsFunc(remaining, func(name string) bool {
		return slices.ContainsFunc(newPlan.Targets, func(planned v1alpha1.RemediationTarget) bool {
			return newTarget(v1alpha1.NodeName(&incident.Spec), &planned).name == name
		})
	})
}

// deleteNamed deletes the RemediationRequest and the ValidationRequest of name, and reports whether the cache has one.
func (r *Reconciler) deleteNamed(ctx context.Context, incident *v1alpha1.Incident, name string) (bool, error) {
	request, err := r.remediationRequests.Get(ctx, incident, name)
	if err != nil && !errors.Is(err, kubeclient.ErrOtherOwner) {
		return false, fmt.Errorf("failed to find the RemediationRequest: %w", err)
	}

	validation, err := r.validationRequests.Get(ctx, incident, name)
	if err != nil && !errors.Is(err, kubeclient.ErrOtherOwner) {
		return false, fmt.Errorf("failed to find the ValidationRequest: %w", err)
	}

	var cached []client.Object

	if request != nil {
		cached = append(cached, request)
	}

	if validation != nil {
		cached = append(cached, validation)
	}

	for _, obj := range cached {
		if obj.GetDeletionTimestamp() != nil {
			continue
		}

		uid := obj.GetUID()
		if err := r.client.Delete(ctx, obj, client.Preconditions{UID: &uid}); client.IgnoreNotFound(err) != nil {
			return false, fmt.Errorf("failed to delete the request: %w", err)
		}

		klog.FromContext(ctx).V(2).Info("Deleted the request of the old plan", "request", obj.GetName())
	}

	return len(cached) > 0, nil
}

// runSteps runs the first ladder step of each entity of plan, the node first, and gives Remediated.
func (r *Reconciler) runSteps(ctx context.Context, incident *v1alpha1.Incident,
	plan *v1alpha1.RemediationPlan) (metav1.Condition, time.Duration, error) {
	targets, err := r.targetsOf(ctx, incident, plan)
	if err != nil {
		return metav1.Condition{}, 0, fmt.Errorf("failed to find the targets of the plan: %w", err)
	}

	progresses := make([]progress, 0, len(targets))
	nodeStepRuns := false

	for _, t := range targets {
		p, err := r.progressOf(ctx, incident, plan, t, nodeStepRuns)
		if err != nil {
			return metav1.Condition{}, 0, fmt.Errorf("failed to remediate %s %s: %w", t.entity.Kind, t.entity.Match,
				err)
		}

		nodeStepRuns = nodeStepRuns || t.entity.Kind == v1alpha1.EntityKindNode && p.step == 1 &&
			p.reason == reasonRunning
		progresses = append(progresses, p)
	}

	condition, requeueAfter := step4Remediated(incident, plan, targets, progresses)

	return condition, requeueAfter, nil
}

// progressOf returns where t stands: a problem fails, a new device step waits for the node step, else steps 1 to 3 run.
func (r *Reconciler) progressOf(ctx context.Context, incident *v1alpha1.Incident, plan *v1alpha1.RemediationPlan,
	t target, nodeStepRuns bool) (progress, error) {
	switch {
	case t.problem != "":
		return progress{step: 1, reason: reasonFailed, message: t.problem}, nil
	case t.request == nil && t.entity.Kind != v1alpha1.EntityKindNode && nodeStepRuns:
		return progress{step: 1, reason: reasonRunning, message: fmt.Sprintf(
			"Step 1: %s %s waits for the RemediationRequest of the node", t.entity.Kind, t.entity.Match)}, nil
	}

	request, p, err := r.step1RemediationRequest(ctx, incident, plan, t)
	if err != nil {
		return progress{}, fmt.Errorf("failed to run step 1: %w", err)
	}

	if p.reason != reasonSucceeded {
		return p, nil
	}

	if p := r.step2CoolDown(incident, plan, t, request); p.reason != reasonSucceeded {
		return p, nil
	}

	p, err = r.step3ValidationRequest(ctx, incident, plan, t)
	if err != nil {
		return progress{}, fmt.Errorf("failed to run step 3: %w", err)
	}

	return p, nil
}

// step1RemediationRequest is step 1: it creates the RemediationRequest of t, or follows it until it succeeds.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.createRequest
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRunning
func (r *Reconciler) step1RemediationRequest(ctx context.Context, incident *v1alpha1.Incident,
	plan *v1alpha1.RemediationPlan, t target) (*v1alpha1.RemediationRequest, progress, error) {
	request := t.request
	if request != nil && request.DeletionTimestamp != nil {
		return nil, progress{step: 1, reason: reasonRunning,
			message: "Step 1: waiting for the old RemediationRequest " + request.Name + " to go"}, nil
	}

	if request == nil {
		created, err := r.remediationRequests.Create(ctx, incident, t.entity, t.action, maps.Clone(plan.Parameters))
		if errors.Is(err, kubeclient.ErrOtherOwner) {
			return nil, progress{step: 1, reason: reasonFailed, message: "Cannot remediate " + t.entity.Kind + " " +
				t.entity.Match + ": " + err.Error()}, nil
		}

		if err != nil {
			return nil, progress{}, fmt.Errorf("failed to create the RemediationRequest: %w", err)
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
func (r *Reconciler) step2CoolDown(incident *v1alpha1.Incident, plan *v1alpha1.RemediationPlan, t target,
	request *v1alpha1.RemediationRequest) progress {
	if !slices.ContainsFunc(t.planned, func(planned v1alpha1.EntitySelector) bool {
		return failureOpen(&incident.Spec, plan.Type, planned)
	}) {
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

// step3ValidationRequest is step 3: it follows the ValidationRequest of t, or creates it.
func (r *Reconciler) step3ValidationRequest(ctx context.Context, incident *v1alpha1.Incident,
	plan *v1alpha1.RemediationPlan, t target) (progress, error) {
	validation, err := r.validationRequests.Get(ctx, incident, t.name)
	if errors.Is(err, kubeclient.ErrOtherOwner) {
		return progress{step: 3, reason: reasonFailed, message: "Cannot validate " + t.entity.Kind + " " +
			t.entity.Match + ": " + err.Error()}, nil
	}

	if err != nil {
		return progress{}, fmt.Errorf("failed to find the ValidationRequest: %w", err)
	}

	if validation != nil && validation.DeletionTimestamp != nil {
		return progress{step: 3, reason: reasonRunning,
			message: "Step 3: waiting for the old ValidationRequest " + validation.Name + " to go"}, nil
	}

	if validation != nil {
		return validationProgress(validation), nil
	}

	p, err := r.createValidation(ctx, incident, t, testsOf(plan, t))
	if err != nil {
		return progress{}, fmt.Errorf("failed to start the validation: %w", err)
	}

	return p, nil
}

// createValidation creates the ValidationRequest of t with tests: with no test t passes, with too many it fails.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.createValidationRequestIfRequested
func (r *Reconciler) createValidation(ctx context.Context, incident *v1alpha1.Incident, t target,
	tests []string) (progress, error) {
	switch {
	case len(tests) == 0:
		return progress{step: 3, reason: reasonSucceeded}, nil
	case len(tests) > maxTests:
		return progress{step: 3, reason: reasonFailed, message: fmt.Sprintf("%s %s has %d validation tests from "+
			"its rule and its impacts: a ValidationRequest runs at most %d", t.entity.Kind, t.entity.Match,
			len(tests), maxTests)}, nil
	}

	created, err := r.validationRequests.Create(ctx, incident, t.name,
		validationTarget(v1alpha1.NodeName(&incident.Spec), t.entity), tests)
	if errors.Is(err, kubeclient.ErrOtherOwner) {
		return progress{step: 3, reason: reasonFailed, message: "Cannot validate " + t.entity.Kind + " " +
			t.entity.Match + ": " + err.Error()}, nil
	}

	if err != nil {
		return progress{}, fmt.Errorf("failed to create the ValidationRequest: %w", err)
	}

	return validationProgress(created), nil
}

// validationProgress returns where step 3 stands from the state of validation.
func validationProgress(validation *v1alpha1.ValidationRequest) progress {
	state, message := validationrequests.StateOf(validation)

	switch state {
	case validationrequests.StateSucceeded:
		return progress{step: 3, reason: reasonSucceeded}
	case validationrequests.StateFailed:
		return progress{step: 3, reason: reasonFailed, message: message}
	case validationrequests.StateInProgress:
	}

	return progress{step: 3, reason: reasonRunning, message: "Step 3: waiting for the ValidationRequest " +
		validation.Name}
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
	case !slices.ContainsFunc(targets, func(t target) bool { return len(testsOf(plan, t)) > 0 }):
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
