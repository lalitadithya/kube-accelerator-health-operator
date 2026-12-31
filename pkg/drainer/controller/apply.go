package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	drainerpods "github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/pods"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// apply runs the next step of plan, which started at startedAt, on the pods of the node now, and of its DrainRequest.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runDrains
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runDrain
func (r *Reconciler) apply(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.DrainPlan,
	startedAt *metav1.Time,
) (metav1.Condition, time.Duration, error) {
	logger := klog.FromContext(ctx)
	name := incident.Spec.NodeMeta.Name
	now := time.Now()
	running := incidentv1alpha1.StageCondition(
		incident,
		conditionType,
		incidentv1alpha1.ReasonInProgress,
		"Draining "+scopeOf(plan),
	)

	podPolicies, err := r.podPolicies(plan)
	if err != nil {
		return incidentv1alpha1.StageCondition(
				incident,
				conditionType,
				incidentv1alpha1.ReasonFailed,
				"Cannot drain: "+err.Error(),
			), 0,
			fmt.Errorf("failed to drain node %s: %w", name, err)
	}

	action, err := r.evaluator.EvaluateRecordedDrain(ctx, name, podPolicies, plan.Devices, now)
	if err != nil {
		err = fmt.Errorf("failed to evaluate the drain of node %s: %w", name, err)

		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonInProgress,
			running.Message+": "+err.Error(),
		), 0, err
	}

	drainRequest, err := r.runExternalDrain(ctx, incident, plan, action.Pods)
	if err != nil {
		err = fmt.Errorf("failed to give the pods of node %s to a drain plugin: %w", name, err)

		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonInProgress,
			running.Message+": "+err.Error(),
		), 0, err
	}

	switch {
	case action.Action == evaluator.ActionUpdateStatus && drainRequest != nil:
		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonInProgress,
			"Waiting for the DrainRequest "+client.ObjectKeyFromObject(drainRequest).String(),
		), 0, nil
	case action.Action == evaluator.ActionUpdateStatus:
		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonSucceeded,
			"Drained "+scopeOf(plan),
		), 0, nil
	}

	deleteAt, err := r.runAction(ctx, action, name, startedAt.Time, now)
	if err != nil {
		err = fmt.Errorf("failed to run the %s step of the drain: %w", action.Action, err)
		refused := incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonInProgress,
			running.Message+": "+err.Error(),
		)

		if errors.Is(err, sharederrors.ErrRefused) {
			logger.V(2).Info("The drain waits: the PodDisruptionBudgets refuse the evictions", "node", name)

			return refused, untilFirst(now, action.NextDeadline, now.Add(budgetRetry)), nil
		}

		return refused, 0, err
	}

	requeueAfter := untilFirst(now, action.NextDeadline, deleteAt)

	logger.V(4).Info("The drain runs", "node", name, "action", action.Action, "requeueAfter", requeueAfter)

	running.Message += forcedDeletes(action, deleteAt, now)

	return running, requeueAfter, nil
}

// forcedDeletes names the first pods that the step of DeleteAfterTimeout deletes at deleteAt while it waits, else "".
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.DeletePodsAfterTimeout
func forcedDeletes(action *evaluator.DrainActionResult, deleteAt time.Time, now time.Time) string {
	waitsToDelete := action.Action == evaluator.ActionEvictWithTimeout && deleteAt.After(now)
	if !waitsToDelete {
		return ""
	}

	names := make([]string, 0, len(action.StepPods))

	for _, pod := range action.StepPods {
		names = append(names, pod.Namespace+"/"+pod.Name)
	}

	slices.Sort(names)

	message := fmt.Sprintf(
		": waiting for these pods to finish, or the drain deletes them at %s: %s",
		deleteAt.UTC().Format(time.RFC3339),
		strings.Join(names[:min(len(names), maxNamedPods)], ", "),
	)

	unnamed := len(names) - maxNamedPods
	if unnamed > 0 {
		message += fmt.Sprintf(", and %d more", unnamed)
	}

	return message
}

// podPolicies compiles the pod policies of plan, after a check of the device kinds and of the label keys of the cache.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.filterPodsUsingEntity
// NVSentinel: node-drainer/pkg/config/pod_policies.go: CompilePodDrainPolicies
func (r *Reconciler) podPolicies(plan *incidentv1alpha1.DrainPlan) (*evaluator.PodPolicyMatcher, error) {
	for _, device := range plan.Devices {
		if _, ok := r.kinds[device.Kind]; !ok {
			return nil, fmt.Errorf("the node-agent records no device of the kind %s", device.Kind)
		}
	}

	for _, key := range healthcache.SelectorKeys(plan.PodPolicies) {
		if !slices.Contains(r.podLabelKeys, key) {
			return nil, fmt.Errorf("the cache keeps no pod label %s of the drain plan", key)
		}
	}

	matcher, err := evaluator.CompilePodDrainPolicies(plan.PodPolicies, r.kinds)
	if err != nil {
		return nil, fmt.Errorf("failed to compile the pod policies of the plan: %w", err)
	}

	return matcher, nil
}

// runAction runs the one action of the step at now, and returns the end of the timeout of DeleteAfterTimeout, or zero.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runDrain
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeCheckCompletion
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeImmediateEviction
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.executeTimeoutEviction
func (r *Reconciler) runAction(
	ctx context.Context,
	action *evaluator.DrainActionResult,
	name string,
	startedAt time.Time,
	now time.Time,
) (_ time.Time, err error) {
	ctx, span := tracing.Start(
		ctx,
		sharedtypes.DrainerController+".drain",
		attribute.Stringer("drain.action", action.Action),
		attribute.Int("drain.pods", len(action.StepPods)),
	)
	defer tracing.End(span, &err)

	logger := klog.FromContext(ctx)

	switch action.Action {
	case evaluator.ActionEvictImmediate:
		if err := drainerpods.EvictAllPodsInImmediateMode(ctx, r.clientset, action.StepPods, action.Timeout); err != nil {
			return time.Time{}, fmt.Errorf("failed to request the evictions: %w", err)
		}
	case evaluator.ActionEvictWithTimeout:
		err := drainerpods.DeletePodsAfterTimeout(ctx, r.clientset, action.StepPods, action.Timeout, startedAt, now)
		if err != nil {
			return time.Time{}, fmt.Errorf("failed to delete the pods after their timeout: %w", err)
		}

		return startedAt.Add(action.Timeout), nil
	case evaluator.ActionCheckCompletion:
		logger.V(2).Info("Pods still running on node, the drain waits for their end",
			"node", name,
			"remainingPods", len(action.StepPods))
	case evaluator.ActionWait, evaluator.ActionUpdateStatus:
	}

	return time.Time{}, nil
}

// untilFirst returns the time from now until the first of deadlines after now, or zero when none comes.
func untilFirst(now time.Time, deadlines ...time.Time) time.Duration {
	var first time.Time

	for _, deadline := range deadlines {
		comesFirst := deadline.After(now) && (first.IsZero() || deadline.Before(first))
		if comesFirst {
			first = deadline
		}
	}

	if first.IsZero() {
		return 0
	}

	return first.Sub(now)
}

// scopeOf describes what the drain of plan moves: the pods of the whole node, or the pods of the failed devices.
func scopeOf(plan *incidentv1alpha1.DrainPlan) string {
	if len(plan.Devices) == 0 {
		return "the node"
	}

	return "the pods of " + stage.DeviceNames(plan.Devices)
}
