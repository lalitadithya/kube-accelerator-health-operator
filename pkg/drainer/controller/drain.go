package controller

// This file ports the pass of node-drainer in Kubernetes mode (nodestore_loop.go) and the execute steps of its
// reconciler (reconciler.go). A drain moves the pods of the whole node, or only the pods of the failed devices (a
// partial drain). The drain section of the Incident replaces the node-drainer section of the NodeHealth object. The
// open failures of the Incident replace the faults of the session.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// lowPriority is the priority of the polls of a drain that runs. The polls wait behind the passes of the nodes that
// need a decision, as in the second lane of the node-drainer queue.
var lowPriority = handler.LowPriority

// drainNode runs one pass for the node of an Incident, in three steps: cancelIfSessionEnded, decideDrain and runDrain.
// A pass that decides ends after the record, and the next pass acts on the decision. So a crash never acts on a
// decision that the status does not have. The condition Drained is the state of the drain: a node with no condition
// has no decision. A pass writes the status at most once.
//
// A deleted Incident gets no new drain, no eviction and no poll. The quarantine stage lifts its quarantine, and the end
// of the quarantine cancels a drain in progress.
func (r *Reconciler) drainNode(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)
	name := incident.Name

	conditions := incident.Status.Conditions
	drained := v1alpha1.ConditionReason(conditions, v1alpha1.ConditionDrained)
	resolved := v1alpha1.IncidentResolved(&incident.Spec)

	if cancelled, err := r.cancelIfSessionEnded(ctx, incident, drained, resolved); cancelled {
		return reconcile.Result{}, err
	}

	if incident.DeletionTimestamp != nil || !meta.IsStatusConditionTrue(conditions, v1alpha1.ConditionQuarantined) {
		return reconcile.Result{}, nil
	}

	// The Node watch queues the Incident again when the cache gets the Node.
	if _, err := r.informers.GetNode(ctx, name); err != nil {
		logger.V(4).Info("The Incident has no Node in the cache", "error", err)

		return reconcile.Result{}, nil
	}

	drain := incident.Status.Drain

	switch drained {
	case "", v1alpha1.ReasonCancelled:
		// A resolved Incident needs no drain. The pass decides a cancelled drain again when a failure is open.
		if resolved {
			return reconcile.Result{}, nil
		}

		return reconcile.Result{}, r.decideDrain(ctx, incident)
	case v1alpha1.ReasonInProgress:
		// The decision records the section and the condition together, so a condition with no section needs a new
		// decision.
		if drain == nil {
			return reconcile.Result{}, r.decideDrain(ctx, incident)
		}

		return r.runDrain(ctx, incident, drain)
	default:
		return reconcile.Result{}, nil // the drain ended
	}
}

// cancelIfSessionEnded is step 1, the session check. It ports endOldSession of node-drainer. It cancels a drain in
// progress when the Incident has no open failure, or when the quarantine no longer holds the node. It returns true
// when it cancels the drain.
func (r *Reconciler) cancelIfSessionEnded(ctx context.Context, incident *v1alpha1.Incident, drained string,
	resolved bool) (bool, error) {
	if drained != v1alpha1.ReasonInProgress {
		return false, nil
	}

	conditions := incident.Status.Conditions

	switch {
	case resolved:
		return true, r.cancelDrain(ctx, incident, "the failures of the node are resolved")
	case !v1alpha1.QuarantineHolds(conditions):
		return true, r.cancelDrain(ctx, incident, stage.QuarantineEnded)
	}

	return false, nil
}

// decideDrain is step 2, the drain decision. It decides on the cached Node, with the cordon, the taints and the
// labels that the quarantine section records. The cache can lag the Node update of the quarantine stage. It records
// the decision and the start of the drain in one write.
func (r *Reconciler) decideDrain(ctx context.Context, incident *v1alpha1.Incident) error {
	node, err := r.informers.GetNode(ctx, incident.Name)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return err
	}

	node, err = withQuarantine(ctx, node, incident.Status.Quarantine)
	if err != nil {
		return err
	}

	decision, err := r.evaluator.EvaluateFault(ctx, node)
	if err != nil {
		return fmt.Errorf("failed to decide the drain of node %s: %w", incident.Name, err)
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

	if err := r.store.RecordDrain(ctx, incident, drain, condition); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Recorded the drain decision", "node", incident.Name, "ruleSet",
		decision.RuleSet, "reason", condition.Reason, "devices", devices)

	return nil
}

// runDrain is step 3, the drain result. It runs the next step of the drain in progress, and records the condition
// Drained True when no selected pod stays. A drain that runs, and a failed step, poll again after pollInterval.
func (r *Reconciler) runDrain(ctx context.Context, incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus) (
	reconcile.Result, error) {
	logger := klog.FromContext(ctx)
	name := incident.Name

	// A failure that needs the whole node, or another failed device, widens a partial drain before its next step.
	if widened, ok := r.widenedDrain(ctx, incident, drain); ok {
		return r.recordWidened(ctx, incident, widened)
	}

	action, err := r.evaluator.EvaluateRecordedDrain(ctx, name, drain.RuleSet, drain.Devices)
	if err != nil {
		logger.Error(err, "Failed to evaluate the drain", "node", name)

		return r.poll(), nil
	}

	switch action.Action {
	case evaluator.ActionUpdateStatus:
		return reconcile.Result{}, r.recordSucceeded(ctx, incident, drain)
	case evaluator.ActionEvictImmediate:
		err = r.executeImmediateEviction(ctx, action, name)
	case evaluator.ActionEvictWithTimeout:
		err = r.executeTimeoutEviction(ctx, action, name, drain.StartTime.Time)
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

// recordWidened records the widened drain, with the condition Drained False and the reason InProgress. The next poll
// runs the next step of the drain.
func (r *Reconciler) recordWidened(ctx context.Context, incident *v1alpha1.Incident,
	widened *v1alpha1.DrainStatus) (reconcile.Result, error) {
	condition := drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
		"Draining "+drainScope(widened)+" with the rule set "+widened.RuleSet)
	if err := r.store.RecordDrain(ctx, incident, widened, condition); err != nil {
		return reconcile.Result{}, err
	}

	klog.FromContext(ctx).V(2).Info("Widened the partial drain", "node", incident.Name, "devices", widened.Devices)

	return r.poll(), nil
}

// recordSucceeded records the end of the drain: the condition Drained True with the reason Succeeded.
func (r *Reconciler) recordSucceeded(ctx context.Context, incident *v1alpha1.Incident,
	drain *v1alpha1.DrainStatus) error {
	condition := drainedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
		"Drained "+drainScope(drain)+" with the rule set "+drain.RuleSet)
	if err := r.store.RecordDrain(ctx, incident, drain, condition); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Drained node", "node", incident.Name, "ruleSet", drain.RuleSet, "devices",
		drain.Devices)

	return nil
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

	names := make([]string, 0, len(drain.Devices))
	for _, device := range drain.Devices {
		names = append(names, device.Kind+" "+device.Match)
	}

	return "the pods of " + strings.Join(names, ", ")
}

// poll queues the node again after pollInterval, behind the nodes that need a decision.
func (r *Reconciler) poll() reconcile.Result {
	return reconcile.Result{RequeueAfter: pollInterval, Priority: &lowPriority}
}

// isRequeueSignal reports whether err is the wait of a drain that runs, not a failure.
func isRequeueSignal(err error) bool {
	if err == nil {
		return false
	}

	message := err.Error()

	return strings.Contains(message, "requeu") || strings.Contains(message, "waiting for")
}

// sessionEnded is the cancel check of a timeout eviction. It reads the Incident again from the store. It returns true
// when the condition Quarantined is not True, when the Incident has no open failure or is deleted, or when the read
// fails. So a failed read never force-deletes a pod.
func (r *Reconciler) sessionEnded(ctx context.Context, name string) bool {
	cur, err := r.store.Get(ctx, name)

	return err != nil || cur == nil || cur.DeletionTimestamp != nil ||
		!meta.IsStatusConditionTrue(cur.Status.Conditions, v1alpha1.ConditionQuarantined) ||
		v1alpha1.IncidentResolved(&cur.Spec)
}

// executeImmediateEviction requests the eviction of the selected pods in each namespace. After the requests, it
// returns a wait, so that the next poll checks the pods.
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

// executeTimeoutEviction runs the DeleteAfterTimeout step. The timeout starts at startedAt, the start of the drain. It
// runs the cancel check sessionEnded before DeletePodsAfterTimeout, and again when DeletePodsAfterTimeout fails. It
// returns errStoppedAtCancelCheck when the session ended.
func (r *Reconciler) executeTimeoutEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string, startedAt time.Time) error {
	if r.sessionEnded(ctx, nodeName) {
		return errStoppedAtCancelCheck
	}

	if err := r.informers.DeletePodsAfterTimeout(ctx, nodeName, action.Namespaces, action.Timeout, startedAt,
		action.Devices, action.PodFilter); err != nil {
		if r.sessionEnded(ctx, nodeName) {
			return errStoppedAtCancelCheck
		}

		return fmt.Errorf("failed timeout eviction for node %s: %w", nodeName, err)
	}

	return fmt.Errorf("timeout eviction initiated, requeuing for status verification")
}

// errStoppedAtCancelCheck is the wait of a timeout eviction that stopped at its cancel check. The next pass runs the
// session check.
var errStoppedAtCancelCheck = fmt.Errorf(
	"waiting for the session check: the timeout eviction stopped at its cancel check")

// executeCheckCompletion is the WaitForCompletion step: it reads the selected pods, and evicts none. It returns a wait
// while a pod stays, and also after the last pod ends: the next poll records the end of the drain.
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

// cancelDrain records the condition Drained False with the reason Cancelled, and keeps the drain section. why tells
// why the drain stops. The pods that left the node do not come back.
func (r *Reconciler) cancelDrain(ctx context.Context, incident *v1alpha1.Incident, why string) error {
	condition := drainedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonCancelled,
		"The drain is cancelled: "+why)
	if err := r.store.RecordDrain(ctx, incident, incident.Status.Drain, condition); err != nil {
		return err
	}

	klog.FromContext(ctx).V(2).Info("Cancelled the drain", "node", incident.Name, "message", condition.Message)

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
