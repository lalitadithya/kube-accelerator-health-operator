package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/podutil"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// apply runs the next step of newPlan on the pods of the node now, also as a repair; false: it always takes newPlan.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runDrains
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runDrain
func (r *Reconciler) apply(ctx context.Context, incident *v1alpha1.Incident,
	_, newPlan *v1alpha1.DrainPlan) (metav1.Condition, bool, time.Duration, error) {
	if newPlan == nil {
		return drainedCondition(incident, reasonStopped, "Nothing to drain"), false, 0, nil
	}

	name := v1alpha1.NodeName(&incident.Spec)
	running := drainedCondition(incident, reasonRunning, "Draining "+scopeOf(newPlan))

	podPolicies, err := r.podPolicies(name, newPlan)
	if err != nil {
		return drainedCondition(incident, reasonFailed, "Cannot drain: "+err.Error()), false, 0,
			fmt.Errorf("failed to drain node %s: %w", name, err)
	}

	action, err := r.evaluator.EvaluateRecordedDrain(ctx, name, podPolicies, newPlan.Devices)
	if err != nil {
		return running, false, 0, fmt.Errorf("failed to evaluate the drain of node %s: %w", name, err)
	}

	if action.Action == evaluator.ActionUpdateStatus {
		return drainedCondition(incident, reasonSucceeded, "Drained "+scopeOf(newPlan)), false, 0, nil
	}

	timeout, err := r.runAction(ctx, action, name, incident.CreationTimestamp.Time)
	if err != nil {
		return running, false, 0, err
	}

	requeueAfter := untilFirst(time.Now(), action.NextDeadline, timeout)

	klog.FromContext(ctx).V(4).Info("The drain runs", "node", name, "action", action.Action, "requeueAfter",
		requeueAfter)

	return running, false, requeueAfter, nil
}

// podPolicies compiles the pod policies of plan, after a check of the device kinds and of the label keys of the cache.
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NodeDrainEvaluator.eventDrainScope
func (r *Reconciler) podPolicies(node string, plan *v1alpha1.DrainPlan) (*evaluator.PodPolicyMatcher, error) {
	for _, device := range plan.Devices {
		if _, ok := r.kinds[device.Kind]; !ok {
			return nil, fmt.Errorf("the pod device mapper records no device of the kind %s, so a partial drain of "+
				"node %s cannot find the pods of %s %s", device.Kind, node, device.Kind, device.Match)
		}
	}

	for _, key := range cache.SelectorKeys(plan.Policies) {
		if !slices.Contains(r.podLabelKeys, key) {
			return nil, fmt.Errorf("the cache keeps no pod label %s of the drain plan, so the drain of node %s cannot "+
				"select its pods", key, node)
		}
	}

	return evaluator.CompilePodDrainPolicies(plan.Policies)
}

// runAction runs the one action of the step, and returns the timeout of DeleteAfterTimeout from startedAt, or zero.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeCheckCompletion
func (r *Reconciler) runAction(ctx context.Context, action *evaluator.DrainActionResult, name string,
	startedAt time.Time) (time.Time, error) {
	switch action.Action {
	case evaluator.ActionEvictImmediate:
		return time.Time{}, r.executeImmediateEviction(ctx, action, name)
	case evaluator.ActionEvictWithTimeout:
		return startedAt.Add(action.Timeout), r.executeTimeoutEviction(ctx, action, name, startedAt)
	case evaluator.ActionCheckCompletion:
		klog.FromContext(ctx).V(2).Info("Pods still running on node, the drain waits for their end", "node", name,
			"remainingPods", action.Pods)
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

// scopeOf describes what the drain of plan moves: the pods of the whole node, or the pods of the failed devices.
func scopeOf(plan *v1alpha1.DrainPlan) string {
	if len(plan.Devices) == 0 {
		return "the node"
	}

	return "the pods of " + stage.DeviceNames(plan.Devices)
}

// executeImmediateEviction requests the eviction of the selected pods in each namespace, and joins the errors.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeImmediateEviction
func (r *Reconciler) executeImmediateEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string) error {
	var errs []error

	for _, namespace := range action.Namespaces {
		if err := podutil.EvictAllPodsInImmediateMode(ctx, r.client, r.clientset, r.kinds, namespace, nodeName,
			action.Devices, action.PodFilter); err != nil {
			errs = append(errs, fmt.Errorf("failed immediate eviction for namespace %s on node %s: %w", namespace,
				nodeName, err))
		}
	}

	return errors.Join(errs...)
}

// executeTimeoutEviction runs the DeleteAfterTimeout step: it deletes the pods after the timeout from startedAt.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeTimeoutEviction
func (r *Reconciler) executeTimeoutEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string, startedAt time.Time) error {
	if err := podutil.DeletePodsAfterTimeout(ctx, r.client, r.clientset, r.kinds, nodeName, action.Namespaces,
		action.Timeout, startedAt, action.Devices, action.PodFilter); err != nil {
		return fmt.Errorf("failed timeout eviction for node %s: %w", nodeName, err)
	}

	return nil
}
