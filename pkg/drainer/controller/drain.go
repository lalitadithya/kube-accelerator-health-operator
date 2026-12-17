package controller

// This file is the business logic of steps 2 and 4 of a pass. It ports the pass of node-drainer in Kubernetes mode
// (nodestore_loop.go) and the execute steps of its reconciler (reconciler.go). A drain moves the pods of the whole
// node, or only the pods of the failed devices (a partial drain). The drain section of the Incident replaces the
// node-drainer section of the NodeHealth object. The open failures of the Incident replace the faults of the session.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// decideDrain is step 2. It returns the recorded drain, unless the drain needs a new decision: a node with no
// condition Drained, a cancelled drain, or a condition with no section. A partial drain that the open failures outgrow
// gives the widened drain. A pass that decides ends after the record, and the next pass acts on the decision. So a
// crash never acts on a decision that the status does not have.
func (r *Reconciler) decideDrain(ctx context.Context, incident *v1alpha1.Incident) (record, bool, error) {
	drain := incident.Status.Drain
	recorded := record{Section: drain}

	if condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionDrained); condition != nil {
		recorded.Condition = *condition
	}

	// The decision records the section and the condition together, so a condition with no section needs a new
	// decision.
	if recorded.Condition.Reason != v1alpha1.ReasonInProgress || drain == nil {
		return r.decide(ctx, incident, recorded)
	}

	// A failure that needs the whole node, or another failed device, widens a partial drain before its next step.
	if widened, ok := r.widenedDrain(ctx, incident, drain); ok {
		klog.FromContext(ctx).V(2).Info("Widened the partial drain", "node", incident.Name, "devices",
			widened.Devices)

		return record{Section: widened, Condition: drainedCondition(incident, metav1.ConditionFalse,
			v1alpha1.ReasonInProgress, "Draining "+drainScope(widened)+" with the rule set "+widened.RuleSet)}, true, nil
	}

	return recorded, false, nil
}

// decide decides the drain. It decides on the cached Node, with the cordon, the taints and the labels that the
// quarantine section records. The cache can lag the Node update of the quarantine stage. The decision holds the start
// of the drain. It decides nothing while the cache has no Node: it then returns recorded, and changed is false.
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident, recorded record) (record, bool, error) {
	node, err := r.informers.GetNode(ctx, incident.Name)
	if apierrors.IsNotFound(err) {
		return recorded, false, nil
	}

	if err != nil {
		return recorded, false, err
	}

	node, err = withQuarantine(ctx, node, incident.Status.Quarantine)
	if err != nil {
		return recorded, false, err
	}

	decision, err := r.evaluator.EvaluateFault(ctx, node)
	if err != nil {
		return recorded, false, fmt.Errorf("failed to decide the drain of node %s: %w", incident.Name, err)
	}

	devices, _ := r.drainDevices(ctx, incident)

	drain := &v1alpha1.DrainStatus{RuleSet: decision.RuleSet, StartTime: new(metav1.Now()), Devices: devices}
	condition := drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
		"Draining "+drainScope(drain)+" with the rule set "+decision.RuleSet)

	if decision.Stopped {
		// A stop with no rule set has no section.
		drain = nil
		if decision.RuleSet != "" {
			drain = &v1alpha1.DrainStatus{RuleSet: decision.RuleSet}
		}

		condition = drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped, stopMessage(decision))
	}

	klog.FromContext(ctx).V(2).Info("Decided the drain", "node", incident.Name, "ruleSet", decision.RuleSet,
		"reason", condition.Reason, "devices", devices)

	return record{Section: drain, Condition: condition}, true, nil
}

// runDrain is step 4. It runs the next step of the drain in progress, and returns the condition Drained True when no
// selected pod stays. A drain in another state needs no action.
//
// A pass waits for no pod. A change of a pod of the node queues the next pass (see drainOfPod). Only a time limit
// that no event marks gives a requeue: the timeout of DeleteAfterTimeout, or the time when a pod crosses a limit of
// the drain (see informers.NextTimeLimit). A failed step returns its error, and the rate limiter runs the pass again.
func (r *Reconciler) runDrain(ctx context.Context, incident *v1alpha1.Incident,
	decision record) (stage.Execution[record], error) {
	drain := decision.Section
	if decision.Condition.Reason != v1alpha1.ReasonInProgress || drain == nil {
		return stage.Execution[record]{}, nil
	}

	logger := klog.FromContext(ctx)
	name := incident.Name

	action, err := r.evaluator.EvaluateRecordedDrain(ctx, name, drain.RuleSet, drain.Devices)
	if err != nil {
		return stage.Execution[record]{}, fmt.Errorf("failed to evaluate the drain of node %s: %w", name, err)
	}

	deadlines := []time.Time{action.NextDeadline}

	// Each step below is the one action of the pass. The evictions or the deletions of one step go to the pods of one
	// mode as one batch.
	switch action.Action {
	case evaluator.ActionUpdateStatus:
		return stage.Changed(record{Section: drain, Condition: drainedCondition(incident, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded, "Drained "+drainScope(drain)+" with the rule set "+drain.RuleSet)}), nil
	case evaluator.ActionEvictImmediate:
		err = r.executeImmediateEviction(ctx, action, name)
	case evaluator.ActionEvictWithTimeout:
		err = r.executeTimeoutEviction(ctx, action, name, drain.StartTime.Time)
		deadlines = append(deadlines, drain.StartTime.Add(action.Timeout))
	case evaluator.ActionCheckCompletion:
		err = r.executeCheckCompletion(ctx, action, name)
	case evaluator.ActionWait:
		// The evaluation waits for a change of the pods, or for a restart with the recorded rule set.
	}

	if err != nil {
		return stage.Execution[record]{}, err
	}

	requeueAfter := untilFirst(time.Now(), deadlines...)

	logger.V(4).Info("The drain runs", "node", name, "action", action.Action, "requeueAfter", requeueAfter)

	return stage.Execution[record]{RequeueAfter: requeueAfter}, nil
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

// withQuarantine returns a copy of node with the cordon, the taints and the labels of the quarantine section q. It
// applies them as the quarantine stage does, but with no log: the copy is not a Node update.
func withQuarantine(ctx context.Context, node *corev1.Node, q *v1alpha1.QuarantineStatus) (*corev1.Node, error) {
	if q == nil {
		return node, nil
	}

	node = node.DeepCopy()
	if err := nodequarantine.Apply(klog.NewContext(ctx, logr.Discard()), node, q); err != nil {
		return nil, fmt.Errorf("failed to apply the quarantine of node %s: %w", node.Name, err)
	}

	return node, nil
}

// drainDevices returns the devices of a partial drain of the Incident, the PartialDrainEntity of NVSentinel: the
// devices of the open failures, when each open failure is of the type DeviceFailed or DeviceDegraded. full is true
// when the drain moves the pods of the whole node: for an open failure of another type, an impact on the node, or a
// device kind that the pod device mapper does not record. The drain cannot find the pods of such a device. An
// Incident with no open failure gives no device, and full is false.
func (r *Reconciler) drainDevices(ctx context.Context, incident *v1alpha1.Incident) (
	devices []v1alpha1.EntitySelector, full bool) {
	for _, entry := range incident.Spec.Incidents {
		if entry.Status == metav1.ConditionFalse {
			continue
		}

		if entry.Type != v1alpha1.IncidentTypeDeviceFailed && entry.Type != v1alpha1.IncidentTypeDeviceDegraded {
			return nil, true
		}

		for _, impact := range entry.Impact {
			device := impact.Selector
			if device.Kind == v1alpha1.EntityKindNode {
				return nil, true
			}

			if !r.informers.SupportsDevice(device.Kind) {
				klog.FromContext(ctx).Info("The pod device mapper records no device of the kind: the drain moves "+
					"the pods of the whole node", "node", incident.Name, "kind", device.Kind)

				return nil, true
			}

			if !slices.Contains(devices, device) {
				devices = append(devices, device)
			}
		}
	}

	slices.SortFunc(devices, func(a, b v1alpha1.EntitySelector) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Match, b.Match))
	})

	return devices, false
}

// widenedDrain returns the drain to record when the open failures of the Incident need more than the partial drain
// that runs: the whole node, or more devices. A failure that ends does not narrow the drain.
func (r *Reconciler) widenedDrain(ctx context.Context, incident *v1alpha1.Incident,
	drain *v1alpha1.DrainStatus) (*v1alpha1.DrainStatus, bool) {
	if len(drain.Devices) == 0 {
		return nil, false
	}

	devices, full := r.drainDevices(ctx, incident)

	widened := drain.DeepCopy()

	switch {
	case full:
		widened.Devices = nil
	default:
		for _, device := range devices {
			if !slices.Contains(widened.Devices, device) {
				widened.Devices = append(widened.Devices, device)
			}
		}

		if len(widened.Devices) == len(drain.Devices) {
			return nil, false
		}
	}

	return widened, true
}

// drainScope describes what the drain moves: the pods of the whole node, or the pods of the failed devices.
func drainScope(drain *v1alpha1.DrainStatus) string {
	if len(drain.Devices) == 0 {
		return "the node"
	}

	return "the pods of " + stage.DeviceNames(drain.Devices)
}

// executeImmediateEviction requests the eviction of the selected pods in each namespace. The pass ends after the
// requests: a change of the pods queues the next pass, which checks them. An eviction is an API action, not a change
// of a field, so it has no server-side apply. A refused eviction, for example by a PodDisruptionBudget, returns its
// error, and the rate limiter runs the pass again.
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
// server-side apply.
func (r *Reconciler) executeTimeoutEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string, startedAt time.Time) error {
	if err := r.informers.DeletePodsAfterTimeout(ctx, nodeName, action.Namespaces, action.Timeout, startedAt,
		action.Devices, action.PodFilter); err != nil {
		return fmt.Errorf("failed timeout eviction for node %s: %w", nodeName, err)
	}

	return nil
}

// executeCheckCompletion is the WaitForCompletion step: it reads the selected pods, and evicts none. The end of the
// last pod queues the pass that records the end of the drain.
func (r *Reconciler) executeCheckCompletion(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string) error {
	logger := klog.FromContext(ctx)

	var remainingPods []string

	for _, namespace := range action.Namespaces {
		pods, err := r.informers.FindEvictablePodsInNamespaceAndNode(ctx, namespace, nodeName, action.Devices,
			action.PodFilter)
		if err != nil {
			return fmt.Errorf("failed to check pods in namespace %s on node %s: %w", namespace, nodeName, err)
		}

		for _, pod := range pods {
			remainingPods = append(remainingPods, fmt.Sprintf("%s/%s", namespace, pod.Name))
		}
	}

	if len(remainingPods) > 0 {
		sort.Strings(remainingPods)

		logger.V(2).Info("Pods still running on node, the drain waits for their end",
			"node", nodeName,
			"remainingPods", remainingPods)

		return nil
	}

	logger.V(2).Info("All pods completed on node", "node", nodeName)

	return nil
}

// drainedCondition returns the condition Drained of the Incident.
func drainedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, status, reason, message)
}

// stopMessage describes a decision that stops the drain.
func stopMessage(decision *evaluator.Decision) string {
	if decision.RuleSet == "" {
		return "No rule set of the DrainPolicies matches the node: it is not drained"
	}

	return "Stopped by the rule set " + decision.RuleSet + ": the node is not drained"
}
