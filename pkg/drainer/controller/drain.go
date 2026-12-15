package controller

// This file is the pass of the node-drainer of NVSentinel in Kubernetes mode (nodestore_loop.go), for the drain by the
// built-in method of the whole node, or of the pods of the failed devices (a partial drain), with the execute steps of
// its reconciler (reconciler.go). The drain section of the status of the Incident is the node-drainer section of the
// NodeHealth object, and the open failures of the Incident are the faults of the session.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
)

// lowPriority is the priority of the polls of a running drain: they wait behind the passes of the nodes that need a
// decision, as the second lane of the queue of node-drainer does.
var lowPriority = handler.LowPriority

// drainNode runs the steps of one pass for the node of an Incident. Step 1, the session check (endOldSession of
// node-drainer), runs the drain only while the quarantine holds the node and a failure is open: a drain that runs when
// the failures of the node are resolved, or when the quarantine ends, records Cancelled, and moves no other pod. Step 2
// decides the drain of a node with no decision, records the decision, and ends the pass: the next pass acts on it, so a
// crash never acts on a decision that is not recorded. A drain that was cancelled is decided again when a failure is
// open again. Step 3 runs the next step of a drain in progress, and records the end of the drain. The condition Drained
// is the state of the drain: no condition is a node with no decision. A pass writes the status at most once, at its
// end. While a drain runs, the node polls every pollInterval, behind the other nodes.
func (r *Reconciler) drainNode(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)
	name := incident.Name

	conditions := incident.Status.Conditions
	drained := v1alpha1.ConditionReason(conditions, v1alpha1.ConditionDrained)
	resolved := v1alpha1.IncidentResolved(&incident.Spec)

	if drained == v1alpha1.ReasonInProgress {
		switch {
		case resolved:
			return reconcile.Result{}, r.cancelDrain(ctx, incident, "the failures of the node are resolved")
		case !v1alpha1.QuarantineHolds(conditions):
			return reconcile.Result{}, r.cancelDrain(ctx, incident, v1alpha1.QuarantineEnd(conditions))
		}
	}

	if !meta.IsStatusConditionTrue(conditions, v1alpha1.ConditionQuarantined) {
		return reconcile.Result{}, nil
	}

	// The node trigger queues a Node that the cache gets later.
	if _, err := r.informers.GetNode(ctx, name); err != nil {
		logger.V(4).Info("The Incident has no Node in the cache", "error", err)

		return reconcile.Result{}, nil
	}

	drain := incident.Status.Drain

	switch drained {
	case "", v1alpha1.ReasonCancelled:
		// A resolved Incident needs no drain. A drain that was cancelled is decided again for the failures that are open
		// again.
		if resolved {
			return reconcile.Result{}, nil
		}

		return reconcile.Result{}, r.decideDrain(ctx, incident)
	case v1alpha1.ReasonInProgress:
		// The decision records the section with the condition, in one write.
		if drain == nil {
			return reconcile.Result{}, r.decideDrain(ctx, incident)
		}

		return r.runDrain(ctx, incident, drain)
	default:
		return reconcile.Result{}, nil // the drain ended
	}
}

// decideDrain is step 2, the drain decision. It decides on the Node from the cache, with the cordon, the taints and
// the labels that the quarantine recorded in the Incident on top, because the cache can lag the update of the Node
// that quarantined it. It records the decision, with the start of the drain for a drain that runs, in one write.
func (r *Reconciler) decideDrain(ctx context.Context, incident *v1alpha1.Incident) error {
	node, err := r.informers.GetNode(ctx, incident.Name)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return err
	}

	decision, err := r.evaluator.EvaluateFault(ctx, withQuarantine(node, incident.Status.Quarantine))
	if err != nil {
		return fmt.Errorf("failed to decide the drain of node %s: %w", incident.Name, err)
	}

	devices, _ := r.drainDevices(ctx, incident)

	drain := &v1alpha1.DrainStatus{RuleSet: decision.RuleSet, StartTime: new(metav1.Now()), Devices: devices}
	condition := drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
		"Draining "+drainScope(drain)+" with the rule set "+decision.RuleSet)

	if decision.Stopped {
		// A drain that no rule set decided has no data: it has no section.
		drain = nil
		if decision.RuleSet != "" {
			drain = &v1alpha1.DrainStatus{RuleSet: decision.RuleSet}
		}

		condition = drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped, stopMessage(decision))
	}

	if err := r.recordDrain(ctx, incident, drain, condition); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Recorded the drain decision", "node", incident.Name, "ruleSet",
		decision.RuleSet, "reason", condition.Reason, "devices", devices)

	return nil
}

// runDrain is step 3, the drain result. It runs the next step of the drain in progress, and records the condition
// Drained True when no selected pod is left. A drain that runs polls every pollInterval; a failed step polls the same
// way.
func (r *Reconciler) runDrain(ctx context.Context, incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus) (
	reconcile.Result, error) {
	logger := klog.FromContext(ctx)
	name := incident.Name

	// A failure that needs the whole node, or another failed device, widens a partial drain before its next step.
	if widened, ok := r.widenedDrain(ctx, incident, drain); ok {
		condition := drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Draining "+drainScope(widened)+" with the rule set "+widened.RuleSet)
		if err := r.recordDrain(ctx, incident, widened, condition); err != nil {
			return reconcile.Result{}, err
		}

		logger.V(2).Info("Widened the partial drain", "node", name, "devices", widened.Devices)

		return r.poll(), nil
	}

	action, err := r.evaluator.EvaluateRecordedDrain(ctx, name, drain.RuleSet, drain.Devices)
	if err != nil {
		logger.Error(err, "Failed to evaluate the drain", "node", name)

		return r.poll(), nil
	}

	switch action.Action {
	case evaluator.ActionUpdateStatus:
		condition := drainedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"Drained "+drainScope(drain)+" with the rule set "+drain.RuleSet)
		if err := r.recordDrain(ctx, incident, drain, condition); err != nil {
			return reconcile.Result{}, err
		}

		logger.V(2).Info("Drained node", "node", name, "ruleSet", drain.RuleSet, "devices", drain.Devices)

		return reconcile.Result{}, nil
	case evaluator.ActionEvictImmediate:
		err = r.executeImmediateEviction(ctx, action, name)
	case evaluator.ActionEvictWithTimeout:
		err = r.executeTimeoutEviction(ctx, action, name, drain.StartTime.Time, r.sessionEnded(ctx, name))
	case evaluator.ActionCheckCompletion:
		err = r.executeCheckCompletion(ctx, action, name)
	case evaluator.ActionWait:
		err = fmt.Errorf("waiting for retry delay: %v", action.WaitDelay)
	}

	if err != nil && !isRequeueSignal(err) {
		logger.Error(err, "The drain step failed", "node", name, "action", action.Action)
	} else {
		logger.V(4).Info("The drain runs", "node", name, "action", action.Action, "step", err)
	}

	return r.poll(), nil
}

// withQuarantine returns a copy of node with what the quarantine q applied to it, as the quarantine stage records it
// in the Incident: the cordon, the taints and the labels.
func withQuarantine(node *corev1.Node, q *v1alpha1.QuarantineStatus) *corev1.Node {
	if q == nil {
		return node
	}

	node = node.DeepCopy()

	if q.Cordoned {
		node.Spec.Unschedulable = true
	}

	for _, taint := range q.Taints {
		i := slices.IndexFunc(node.Spec.Taints, func(t corev1.Taint) bool {
			return t.Key == taint.Key && t.Effect == taint.Effect
		})
		if i < 0 {
			node.Spec.Taints = append(node.Spec.Taints, corev1.Taint{Key: taint.Key, Effect: taint.Effect})
			i = len(node.Spec.Taints) - 1
		}

		node.Spec.Taints[i].Value = taint.Value
	}

	if len(q.Labels) > 0 && node.Labels == nil {
		node.Labels = make(map[string]string, len(q.Labels))
	}

	for _, label := range q.Labels {
		node.Labels[label.Key] = label.Value
	}

	return node
}

// drainDevices returns the devices of a partial drain of the Incident, the PartialDrainEntity of NVSentinel: the
// devices of its open failures, when each open failure is a failure of a device, such as a GPU that needs a reset.
// full is true when the drain moves the pods of the whole node: an open failure is of the node, or the pod device
// mapper does not record the devices of its kind, so the drain cannot find their pods. An Incident with no open
// failure has no device, and full is false.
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

	names := make([]string, 0, len(drain.Devices))
	for _, device := range drain.Devices {
		names = append(names, device.Kind+" "+device.Match)
	}

	return "the pods of " + strings.Join(names, ", ")
}

// poll requeues a node whose drain runs after pollInterval, behind the nodes that need a decision.
func (r *Reconciler) poll() reconcile.Result {
	return reconcile.Result{RequeueAfter: pollInterval, Priority: &lowPriority}
}

// isRequeueSignal reports whether err is the wait of a running drain, not a failure.
func isRequeueSignal(err error) bool {
	if err == nil {
		return false
	}

	message := err.Error()

	return strings.Contains(message, "requeu") || strings.Contains(message, "waiting for")
}

// sessionEnded returns the cancel check of a timeout eviction. It reads the Incident again. It is true when the
// quarantine no longer holds the node, when the failures of the node are resolved, or when the Incident cannot be read.
// So a failed read never force-deletes a pod.
func (r *Reconciler) sessionEnded(ctx context.Context, name string) func() bool {
	return func() bool {
		cur, err := r.store.Get(ctx, name)

		return err != nil || cur == nil ||
			!meta.IsStatusConditionTrue(cur.Status.Conditions, v1alpha1.ConditionQuarantined) ||
			v1alpha1.IncidentResolved(&cur.Spec)
	}
}

func (r *Reconciler) executeImmediateEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string) error {
	for _, namespace := range action.Namespaces {
		if err := r.informers.EvictAllPodsInImmediateMode(ctx, namespace, nodeName, action.Devices,
			action.PodFilter); err != nil {
			return fmt.Errorf("failed immediate eviction for namespace %s on node %s: %w", namespace, nodeName, err)
		}
	}

	return fmt.Errorf("immediate eviction completed, requeuing for status verification")
}

// executeTimeoutEviction runs the filtered deadline-based drain, whose timeout starts at startedAt. It calls cancelled
// before DeletePodsAfterTimeout, and again when DeletePodsAfterTimeout returns an error. It returns a wait when
// cancelled reports true. Otherwise, it returns an error that requeues the drain to verify completion.
func (r *Reconciler) executeTimeoutEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string, startedAt time.Time, cancelled func() bool) error {
	if cancelled() {
		return errStoppedAtCancelCheck
	}

	if err := r.informers.DeletePodsAfterTimeout(ctx, nodeName, action.Namespaces, action.Timeout, startedAt,
		action.Devices, action.PodFilter); err != nil {
		if cancelled() {
			return errStoppedAtCancelCheck
		}

		return fmt.Errorf("failed timeout eviction for node %s: %w", nodeName, err)
	}

	return fmt.Errorf("timeout eviction initiated, requeuing for status verification")
}

// errStoppedAtCancelCheck is the wait of a timeout eviction that stopped at its cancel check. The next pass runs the
// session check.
var errStoppedAtCancelCheck = fmt.Errorf("waiting for the session check: the timeout eviction stopped at its cancel check")

// executeCheckCompletion observes the action's selected pods without evicting them.
// It requeues while pods remain and again after completion so the evaluator can update status.
func (r *Reconciler) executeCheckCompletion(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string) error {
	logger := klog.FromContext(ctx)

	allPodsComplete := true

	var remainingPods []string

	for _, namespace := range action.Namespaces {
		pods, err := r.informers.FindEvictablePodsInNamespaceAndNode(ctx, namespace, nodeName, action.Devices,
			action.PodFilter)
		if err != nil {
			return fmt.Errorf("failed to check pods in namespace %s on node %s: %w", namespace, nodeName, err)
		}

		if len(pods) > 0 {
			allPodsComplete = false

			for _, pod := range pods {
				remainingPods = append(remainingPods, fmt.Sprintf("%s/%s", namespace, pod.Name))
			}
		}
	}

	if !allPodsComplete {
		sort.Strings(remainingPods)

		logger.V(2).Info("Pods still running on node, requeuing for later check",
			"node", nodeName,
			"remainingPods", remainingPods)

		return fmt.Errorf("waiting for pods to complete: %d pods remaining", len(remainingPods))
	}

	logger.V(2).Info("All pods completed on node", "node", nodeName)

	return fmt.Errorf("pod completion verified, requeuing for status update")
}

// cancelDrain records the end of a drain that runs when the failures of its node are resolved, or when the quarantine
// of its node ends: the condition Drained False with the reason Cancelled, and the drain section as it is. why says
// why the drain stops. The pods that left the node stay away.
func (r *Reconciler) cancelDrain(ctx context.Context, incident *v1alpha1.Incident, why string) error {
	condition := drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonCancelled,
		"The drain is cancelled: "+why)
	if err := r.recordDrain(ctx, incident, incident.Status.Drain, condition); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Cancelled the drain", "node", incident.Name, "message", condition.Message)

	return nil
}

// recordDrain writes the drain section of the Incident and the condition Drained, in the one write of the pass.
func (r *Reconciler) recordDrain(ctx context.Context, incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus,
	condition metav1.Condition) error {
	if err := r.store.RecordDrain(ctx, incident, drain, condition); err != nil {
		return fmt.Errorf("failed to record the drain section of node %s: %w", incident.Name, err)
	}

	return nil
}

// drainedCondition returns the condition Drained of the Incident. It keeps the time of the last transition of the
// condition while its status stays.
func drainedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	conditions := append([]metav1.Condition(nil), incident.Status.Conditions...)

	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               v1alpha1.ConditionDrained,
		Status:             status,
		ObservedGeneration: incident.Generation,
		Reason:             reason,
		Message:            message,
	})

	return *meta.FindStatusCondition(conditions, v1alpha1.ConditionDrained)
}

// stopMessage describes a decision that stops the drain.
func stopMessage(decision *evaluator.Decision) string {
	if decision.RuleSet == "" {
		return "No rule set of the DrainPolicies matches the node: it is not drained"
	}

	return "Stopped by the rule set " + decision.RuleSet + ": the node is not drained"
}
