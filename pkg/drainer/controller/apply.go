package controller

import (
	"context"
	"fmt"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/podutil"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// apply runs the next step of plan on the pods of the node now, also as a repair, and the step of its DrainRequest.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runDrains
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runDrain
func (r *Reconciler) apply(ctx context.Context, incident *v1alpha1.Incident,
	plan *v1alpha1.DrainPlan) (metav1.Condition, time.Duration, error) {
	if plan == nil {
		return drainedCondition(incident, reasonStopped, "Nothing to drain"), 0, nil
	}

	name := v1alpha1.NodeName(&incident.Spec)
	running := drainedCondition(incident, reasonRunning, "Draining "+scopeOf(plan))

	podPolicies, err := r.podPolicies(name, plan)
	if err != nil {
		return drainedCondition(incident, reasonFailed, "Cannot drain: "+err.Error()), 0,
			fmt.Errorf("failed to drain node %s: %w", name, err)
	}

	action, err := r.evaluator.EvaluateRecordedDrain(ctx, name, podPolicies, plan.Devices)
	if err != nil {
		return running, 0, fmt.Errorf("failed to evaluate the drain of node %s: %w", name, err)
	}

	request, err := r.runCustomDrain(ctx, incident, plan, action.PodsToDrain)
	if err != nil {
		return running, 0, fmt.Errorf("failed to give the pods of node %s to a drain plugin: %w", name, err)
	}

	switch {
	case action.Action == evaluator.ActionUpdateStatus && request != nil:
		return drainedCondition(incident, reasonRunning, "Waiting for the DrainRequest "+
			client.ObjectKeyFromObject(request).String()), 0, nil
	case action.Action == evaluator.ActionUpdateStatus:
		return drainedCondition(incident, reasonSucceeded, "Drained "+scopeOf(plan)), 0, nil
	}

	timeout, err := r.runAction(ctx, action, name, incident.CreationTimestamp.Time)
	if err != nil {
		return running, 0, fmt.Errorf("failed to run the %s step of the drain: %w", action.Action, err)
	}

	requeueAfter := untilFirst(time.Now(), action.NextDeadline, timeout)

	klog.FromContext(ctx).V(4).Info("The drain runs", "node", name, "action", action.Action, "requeueAfter",
		requeueAfter)

	return running, requeueAfter, nil
}

// podPolicies compiles the pod policies of plan, after a check of the device kinds and of the label keys of the cache.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.filterPodsUsingEntity
// NVSentinel: node-drainer/pkg/config/pod_policies.go: CompilePodDrainPolicies
func (r *Reconciler) podPolicies(node string, plan *v1alpha1.DrainPlan) (*evaluator.PodPolicyMatcher, error) {
	for _, device := range plan.Devices {
		if _, ok := r.kinds[device.Kind]; !ok {
			return nil, fmt.Errorf("the node-agent records no device of the kind %s, so a partial drain of "+
				"node %s cannot find the pods of %s %s", device.Kind, node, device.Kind, device.Match)
		}
	}

	for _, key := range cache.SelectorKeys(plan.Policies) {
		if !slices.Contains(r.podLabelKeys, key) {
			return nil, fmt.Errorf("the cache keeps no pod label %s of the drain plan, so the drain of node %s cannot "+
				"select its pods", key, node)
		}
	}

	matcher, err := evaluator.CompilePodDrainPolicies(plan.Policies, r.kinds)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the pod policies of the plan: %w", err)
	}

	return matcher, nil
}

// runAction runs the one action of the step, and returns the timeout of DeleteAfterTimeout from startedAt, or zero.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runDrain
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeCheckCompletion
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeImmediateEviction
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeTimeoutEviction
func (r *Reconciler) runAction(ctx context.Context, action *evaluator.DrainActionResult, name string,
	startedAt time.Time) (_ time.Time, err error) {
	ctx, span := tracing.Start(ctx, Name+".drain", attribute.Stringer("drain.action", action.Action),
		attribute.Int("drain.pods", len(action.Pods)))
	defer tracing.End(span, &err)

	switch action.Action {
	case evaluator.ActionEvictImmediate:
		if err := podutil.EvictAllPodsInImmediateMode(ctx, r.clientset, action.Pods); err != nil {
			return time.Time{}, fmt.Errorf("failed to request the evictions: %w", err)
		}
	case evaluator.ActionEvictWithTimeout:
		if err := podutil.DeletePodsAfterTimeout(ctx, r.clientset, action.Pods, action.Timeout,
			startedAt); err != nil {
			return time.Time{}, fmt.Errorf("failed to delete the pods after their timeout: %w", err)
		}

		return startedAt.Add(action.Timeout), nil
	case evaluator.ActionCheckCompletion:
		klog.FromContext(ctx).V(2).Info("Pods still running on node, the drain waits for their end", "node", name,
			"remainingPods", len(action.Pods))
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
