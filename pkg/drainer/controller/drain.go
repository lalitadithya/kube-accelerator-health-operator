package controller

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

// decision is the decision of step 2, which step 4 applies as it is.
type decision struct {
	// drain is the drain section of the decision.
	drain *v1alpha1.DrainStatus
	// condition is the condition Drained of the pass.
	condition metav1.Condition
	// failure is the error of a drain that cannot start or go on, which the pass returns after the record.
	failure error
	// podPolicies are the pod policies of a drain in progress, or nil for a decision that moves no pod.
	podPolicies *evaluator.PodPolicyMatcher
}

// decide is step 2: it decides a new drain, the next step of a drain that started, or Skipped for a resolved Incident.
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

// decideSkipped decides Skipped for a resolved Incident whose drain never started, when the rule turns the drain on.
func (r *Reconciler) decideSkipped(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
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

// decideNewDrain decides a new drain from the open failures and the cached Node, with its start and its devices.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.decideFault
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: joinOrStart
func (r *Reconciler) decideNewDrain(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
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

// decideStartedDrain widens a drain that started when the open failures need more, or else gives its next step.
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

// widen returns the drain that covers the failures of the Incident, or nil when drain covers them already.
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

// checkDevices returns an error when the pod device mapper does not record the kind of a device of devices.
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

// failed returns the decision of a drain that cannot start or go on: the reason Failed, and a failure that wraps err.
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

// execute is step 4: it runs the next step of a drain in progress, and returns the condition and the requeue time.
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

// runAction runs the one action of the step, and returns the timeout of DeleteAfterTimeout from startedAt, or zero.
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
	}

	return time.Time{}, nil
}

// untilFirst returns the time from now until the first of deadlines after now, or zero when none comes.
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

// drained returns the condition Drained Succeeded of a drain that ended.
func drained(incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus) metav1.Condition {
	return drainedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
		"Drained "+scopeOf(drain)+" with the rule "+drain.RuleSet)
}

// executeImmediateEviction requests the eviction of the selected pods in each namespace.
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

// executeTimeoutEviction runs the DeleteAfterTimeout step: it deletes the pods after the timeout from startedAt.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeTimeoutEviction
func (r *Reconciler) executeTimeoutEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string, startedAt time.Time) error {
	if err := r.informers.DeletePodsAfterTimeout(ctx, nodeName, action.Namespaces, action.Timeout, startedAt,
		action.Devices, action.PodFilter); err != nil {
		return fmt.Errorf("failed timeout eviction for node %s: %w", nodeName, err)
	}

	return nil
}

// executeCheckCompletion is the WaitForCompletion step: it moves no pod, and logs the selected pods that stay.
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
