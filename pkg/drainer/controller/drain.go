package controller

// This file is the business logic of steps 2 and 4 of a pass. A drain moves the pods of the whole node, or only the
// pods of the failed devices (a partial drain). The drain section of the Incident replaces the node-drainer section of
// the NodeHealth object. The open failures of the Incident replace the faults of the session. The stage reads the
// quarantine stage only through the condition Quarantined: it trusts the quarantine that the condition reports.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// decision is the decision of step 2: the drain section, the condition Drained of the pass, and the drain that step 4
// runs. Step 4 applies the decision as it is, and checks nothing again.
type decision struct {
	drain     *v1alpha1.DrainStatus
	condition metav1.Condition
	// failure is the error of a drain that cannot start or go on: for example, the pod device mapper does not record
	// the kind of a device. The pass records the condition and returns failure. The rate limiter then runs the pass
	// again until the cause is gone.
	failure error
	// podPolicies are the pod policies of a drain in progress: step 4 runs the next step of the drain with them. A
	// decision with no pod policies moves no pod, and its condition is the condition of the pass.
	podPolicies *evaluator.PodPolicyMatcher
}

// decide is step 2. Step 1 lets it decide only while the quarantine holds the node. While a failure is open, a node
// with no drain section gets a decision from the PipelinePolicies (see decideNewDrain). A drain that started grows when
// the failures need more, and else runs its next step (see decideStartedDrain).
//
// The resolution of the failures does not stop a drain that started: it runs to its end. A resolved Incident whose
// drain never started gets Skipped (see decideSkipped).
//
// A pass that decides ends after the record, and the next pass acts on the decision. So a crash never acts on a
// decision that the status does not have. Unlike node-drainer, it decides one drain for the Incident, not one for each
// fault.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.decideFaults
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	drain := incident.Status.Drain
	current := stage.CurrentCondition(incident, v1alpha1.ConditionDrained)

	switch {
	case drain == nil && v1alpha1.IncidentResolved(&incident.Spec):
		return r.decideSkipped(ctx, incident)
	case drain == nil:
		return r.decideNewDrain(ctx, incident)
	default:
		return r.decideStartedDrain(ctx, incident, drain, current)
	}
}

// decideSkipped decides for a resolved Incident whose drain never started. The rules read all the failures, the
// resolved ones too. When the rule that decides turns the drain on, the condition is Skipped: the remediation stage
// counts it as done. Else the policy stops the drain, and the stage writes nothing.
func (r *Reconciler) decideSkipped(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	// Step 1 found the Node in the cache. An error ends the pass, and the rate limiter runs it again.
	node, err := r.informers.GetNode(ctx, incident.Name)
	if err != nil {
		return decision{}, fmt.Errorf("failed to read node %s from the cache: %w", incident.Name, err)
	}

	result, err := r.evaluator.EvaluateFault(ctx, pipelinepolicy.AllFailures(incident), node)
	if err != nil || result.Stopped {
		return decision{}, err
	}

	return decision{condition: drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonSkipped,
		"The failures of the node were resolved before the drain started")}, nil
}

// decideNewDrain decides the drain. The rules read the open failures of the Incident and the cached Node as it is. The
// decision holds the start of the drain, its devices and the generation of the Incident, with the condition
// InProgress. When no rule with a drain section matches, or the rule turns the drain off, the policy stops the drain:
// the stage writes nothing. A drain that cannot find its pods does not start (see checkDevices): the decision has no
// drain section, and the condition is Failed.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.decideFault
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: joinOrStart
func (r *Reconciler) decideNewDrain(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	// Step 1 found the Node in the cache. An error ends the pass, and the rate limiter runs it again.
	node, err := r.informers.GetNode(ctx, incident.Name)
	if err != nil {
		return decision{}, fmt.Errorf("failed to read node %s from the cache: %w", incident.Name, err)
	}

	result, err := r.evaluator.EvaluateFault(ctx, pipelinepolicy.OpenFailures(incident), node)
	if err != nil {
		return decision{}, fmt.Errorf("failed to decide the drain of node %s: %w", incident.Name, err)
	}

	if result.Stopped {
		klog.FromContext(ctx).V(2).Info("The policy stops the drain", "node", incident.Name, "ruleSet", result.RuleSet)

		return decision{}, nil
	}

	drain := &v1alpha1.DrainStatus{RuleSet: result.RuleSet, ObservedGeneration: incident.Generation}

	devices, full, err := stage.DrainScope(stage.OpenEntries(&incident.Spec))
	if err == nil && !full {
		err = r.checkDevices(incident.Name, devices)
	}

	if err != nil {
		return failed(incident, nil, "The drain does not start: ", err), nil
	}

	drain.StartTime = new(metav1.Now())
	drain.Devices = devices

	klog.FromContext(ctx).V(2).Info("Decided the drain", "node", incident.Name, "ruleSet", result.RuleSet,
		"devices", drain.Devices)

	return decision{drain: drain, condition: running(incident, drain)}, nil
}

// decideStartedDrain decides a drain that started. A drain grows only after a change of the spec. When the open
// failures need more than the drain covers, the decision widens it to the whole node or to more devices. It does so
// also after the end of the drain. The widened drain keeps its rule and its start, and runs again with InProgress. A
// failure that ends does not narrow the drain.
//
// A partial drain whose devices the pod device mapper does not record stops with Failed. A drain that failed, and
// that covers the open failures again, goes on with InProgress. A drain that ended keeps its condition. A drain in
// progress runs its next step with the pod policies of its rule. When the PipelinePolicies lost the rule, the
// condition shows the cause, and the pass fails.
// NVSentinel: commons/pkg/drain/drain.go: doesDrainCoverPartialEntity
func (r *Reconciler) decideStartedDrain(ctx context.Context, incident *v1alpha1.Incident,
	drain *v1alpha1.DrainStatus, current metav1.Condition) (decision, error) {
	widened, err := r.widen(incident, drain)
	if err != nil {
		return failed(incident, drain, "The drain stops: ", err), nil
	}

	if widened != nil {
		klog.FromContext(ctx).V(2).Info("Widened the drain", "node", incident.Name, "devices", widened.Devices)

		return decision{drain: widened, condition: running(incident, widened)}, nil
	}

	switch current.Reason {
	case "", v1alpha1.ReasonFailed:
		return decision{drain: drain, condition: running(incident, drain)}, nil
	case v1alpha1.ReasonSucceeded:
		return decision{drain: drain, condition: current}, nil
	}

	podPolicies, err := r.evaluator.RecordedPodPolicies(drain.RuleSet)
	if err != nil {
		return decision{drain: drain, condition: drainedCondition(incident, metav1.ConditionFalse,
			v1alpha1.ReasonInProgress, fmt.Sprintf("The drain of %s waits: %v", scopeOf(drain), err)),
			failure: fmt.Errorf("failed to drain node %s: %w", incident.Name, err)}, nil
	}

	return decision{drain: drain, podPolicies: podPolicies}, nil
}

// widen returns the drain that covers the open failures of the Incident: the whole node, or the devices of drain and
// of the failures. It returns nil when drain covers them: a drain of the whole node covers each failure. It returns an
// error for a partial drain of a device kind that the pod device mapper does not record.
//
// After the resolution, the failures keep their types and have no impact left. So the drain grows only to the whole
// node, for a failure that needed it and that was resolved before the drain grew.
func (r *Reconciler) widen(incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus) (*v1alpha1.DrainStatus, error) {
	if len(drain.Devices) == 0 {
		return nil, nil
	}

	entries := stage.OpenEntries(&incident.Spec)
	if v1alpha1.IncidentResolved(&incident.Spec) {
		entries = incident.Spec.Incidents
	}

	devices, full, err := stage.DrainScope(entries)
	if err != nil {
		return nil, err
	}

	widened := drain.DeepCopy()
	widened.ObservedGeneration = incident.Generation

	if full {
		widened.Devices = nil

		return widened, nil
	}

	for _, device := range devices {
		if !slices.Contains(widened.Devices, device) {
			widened.Devices = sortedDevices(append(widened.Devices, device))
		}
	}

	if err := r.checkDevices(incident.Name, widened.Devices); err != nil {
		return nil, err
	}

	if len(widened.Devices) == len(drain.Devices) {
		return nil, nil
	}

	return widened, nil
}

// checkDevices returns an error when the pod device mapper does not record the kind of a device of devices. A partial
// drain then cannot find the pods of the device, so the drain does not start. The drain does not move the pods of the
// whole node in its place: the pass fails until the mapper records the kind, or until the failures change.
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NodeDrainEvaluator.eventDrainScope
func (r *Reconciler) checkDevices(node string, devices []v1alpha1.EntitySelector) error {
	for _, device := range devices {
		if !r.informers.SupportsDevice(device.Kind) {
			return fmt.Errorf("the pod device mapper records no device of the kind %s, so a partial drain of node %s "+
				"cannot find the pods of %s %s", device.Kind, node, device.Kind, device.Match)
		}
	}

	return nil
}

// failed returns the decision of a drain that cannot start or go on: the recorded drain section, the condition Drained
// False with the reason Failed, and the error that the pass returns. The message of the condition starts with what,
// such as "The drain does not start: ", and ends with err.
func failed(incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus, what string, err error) decision {
	return decision{
		drain: drain,
		condition: drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed,
			what+err.Error()),
		failure: fmt.Errorf("failed to drain node %s: %w", incident.Name, err),
	}
}

// sortedDevices returns devices in the order of their kind and name.
func sortedDevices(devices []v1alpha1.EntitySelector) []v1alpha1.EntitySelector {
	slices.SortFunc(devices, func(a, b v1alpha1.EntitySelector) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Match, b.Match))
	})

	return devices
}

// execute is step 4. It applies the decision as it is. A decision with no pod policies moves no pod, and returns its
// condition. Else it runs the next step of the drain in progress: the condition is InProgress while selected pods
// stay, and then Succeeded. The pass that records the end has the generation of the decision or a later one, so the
// drain covers the scope of that generation.
//
// A pass waits for no pod. A change of a pod of the node queues the next pass (see drainOfPod). Only a time limit
// that no event marks gives a requeue: the timeout of DeleteAfterTimeout, or the time when a pod crosses a limit of
// the drain (see informers.NextTimeLimit). A failed step returns its error, and the rate limiter runs the pass again.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runDrains
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runDrain
func (r *Reconciler) execute(ctx context.Context, incident *v1alpha1.Incident,
	d decision) (metav1.Condition, time.Duration, error) {
	if d.podPolicies == nil {
		return d.condition, 0, nil
	}

	drain, name := d.drain, incident.Name

	action, err := r.evaluator.EvaluateRecordedDrain(ctx, name, d.podPolicies, drain.Devices)
	if err != nil {
		return metav1.Condition{}, 0, fmt.Errorf("failed to evaluate the drain of node %s: %w", name, err)
	}

	if action.Action == evaluator.ActionUpdateStatus {
		return drained(incident, drain), 0, nil
	}

	timeout, err := r.runAction(ctx, action, name, drain.StartTime.Time)
	if err != nil {
		return metav1.Condition{}, 0, err
	}

	requeueAfter := untilFirst(time.Now(), action.NextDeadline, timeout)

	klog.FromContext(ctx).V(4).Info("The drain runs", "node", name, "action", action.Action, "requeueAfter",
		requeueAfter)

	return running(incident, drain), requeueAfter, nil
}

// runAction runs the step of the drain that action gives, the one action of the pass: the evictions or the deletions
// of one mode as one batch, or the wait for the pods of the mode WaitForCompletion. It returns the time of the timeout
// of DeleteAfterTimeout, which counts from startedAt, or a zero time.
func (r *Reconciler) runAction(ctx context.Context, action *evaluator.DrainActionResult, name string,
	startedAt time.Time) (time.Time, error) {
	switch action.Action {
	case evaluator.ActionEvictImmediate:
		return time.Time{}, r.executeImmediateEviction(ctx, action, name)
	case evaluator.ActionEvictWithTimeout:
		return startedAt.Add(action.Timeout), r.executeTimeoutEviction(ctx, action, name, startedAt)
	case evaluator.ActionCheckCompletion:
		executeCheckCompletion(ctx, action, name)
	case evaluator.ActionWait, evaluator.ActionUpdateStatus:
		// The evaluation waits for a change of the pods.
	}

	return time.Time{}, nil
}

// untilFirst returns the time from now until the first of deadlines after now, or zero when no deadline comes. A
// deadline that passed is the action of this pass, so it needs no requeue. A zero time is no deadline.
func untilFirst(now time.Time, deadlines ...time.Time) time.Duration {
	var first time.Time

	for _, deadline := range deadlines {
		if deadline.After(now) && (first.IsZero() || deadline.Before(first)) {
			first = deadline
		}
	}

	if first.IsZero() {
		return 0
	}

	return first.Sub(now)
}

// scopeOf describes what the drain moves: the pods of the whole node, or the pods of the failed devices.
func scopeOf(drain *v1alpha1.DrainStatus) string {
	if len(drain.Devices) == 0 {
		return "the node"
	}

	return "the pods of " + stage.DeviceNames(drain.Devices)
}

// running returns the condition Drained InProgress of drain.
func running(incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus) metav1.Condition {
	return drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
		"Draining "+scopeOf(drain)+" with the rule "+drain.RuleSet)
}

// drained returns the condition Drained of a drain that ended: Succeeded, for the whole node or for the pods of the
// devices.
func drained(incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus) metav1.Condition {
	return drainedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
		"Drained "+scopeOf(drain)+" with the rule "+drain.RuleSet)
}

// executeImmediateEviction requests the eviction of the selected pods in each namespace. The pass ends after the
// requests: a change of the pods queues the next pass, which checks them. An eviction is an API action, not a change
// of a field, so it has no server-side apply. A refused eviction, for example by a PodDisruptionBudget, returns its
// error, and the rate limiter runs the pass again.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeImmediateEviction
func (r *Reconciler) executeImmediateEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string) error {
	for _, namespace := range action.Namespaces {
		if err := r.informers.EvictAllPodsInImmediateMode(ctx, namespace, nodeName, action.Devices,
			action.PodFilter); err != nil {
			return fmt.Errorf("failed immediate eviction for namespace %s on node %s: %w", namespace, nodeName, err)
		}
	}

	return nil
}

// executeTimeoutEviction runs the DeleteAfterTimeout step. The timeout starts at startedAt, the start of the drain.
// After the timeout, the step deletes the pods. A deletion is an API action, not a change of a field, so it has no
// server-side apply. Step 1 of the pass replaces the cancel check of node-drainer.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeTimeoutEviction
func (r *Reconciler) executeTimeoutEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string, startedAt time.Time) error {
	if err := r.informers.DeletePodsAfterTimeout(ctx, nodeName, action.Namespaces, action.Timeout, startedAt,
		action.Devices, action.PodFilter); err != nil {
		return fmt.Errorf("failed timeout eviction for node %s: %w", nodeName, err)
	}

	return nil
}

// executeCheckCompletion is the WaitForCompletion step: it evicts no pod, and logs the selected pods that the
// evaluation of the step found. It reads no pod again. The end of the last pod queues the pass that records the end of
// the drain.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeCheckCompletion
func executeCheckCompletion(ctx context.Context, action *evaluator.DrainActionResult, nodeName string) {
	klog.FromContext(ctx).V(2).Info("Pods still running on node, the drain waits for their end",
		"node", nodeName,
		"remainingPods", action.Pods)
}

// drainedCondition returns the condition Drained of the Incident.
func drainedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, status, reason, message)
}
