package controller

// This file is the release of the fault-quarantine of NVSentinel: step 3 of the pass of Kubernetes mode
// (releaseClearedFaults in nodestore_loop.go), with performUncordon and prepareUncordonParams of reconciler.go, and
// UnQuarantineNodeAndRemoveAnnotations of the FaultQuarantineClient. fault-quarantine hands a node off when the faults of
// its session clear and its events require validation tests: it creates a ValidationRequest, keeps the cordon and the
// taints, and the lifecycle-manager lifts them when the ValidationRequest succeeds (applySchedulingGateRelease). Here
// the quarantine stage lifts the whole quarantine itself, when the Incident is resolved and its node passed its
// revalidation, as the design document says: "When it passes, the core lifts the quarantine." The status of the
// Incident replaces the quarantine annotations and the validation session of the Node.

import (
	"context"
	"fmt"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// releaseStep is what step 3 does with the quarantine of a resolved Incident.
type releaseStep int

const (
	// releaseNow lifts the quarantine.
	releaseNow releaseStep = iota
	// releasePause keeps the quarantine until the node completes its validation: the condition Quarantined is False,
	// with the reason Paused.
	releasePause
	// releaseHold keeps the quarantine of a node that failed its revalidation: the condition Quarantined stays True.
	releaseHold
)

/*
decideRelease decides the release of the quarantine of a resolved Incident, from the remediation and the revalidation
of its node: the conditions Remediated and Revalidated, which are their states.
  - A revalidation that succeeded lifts the quarantine. A rule of the RemediationPolicies with no test gives such a
    revalidation at once, so a node with no validation is released when the Incident is resolved.
  - A node with no remediation has nothing to revalidate: the quarantine is lifted. This is the node of a failure that
    resolved before its drain or its remediation, or that no recovery step acts on, as fault-quarantine releases a node
    whose session has no test, or did not complete a drain.
  - A remediation that runs, or that ended with no revalidation yet, pauses the release: the remediation stage
    revalidates the node after a remediation that succeeded, and when the Incident is resolved after one that failed,
    that a rule stopped, or that the resolution cancelled.
  - A revalidation that failed holds the quarantine: the node failed its tests. The design document then tries the
    next step of the recovery ladder, which the remediation stage does not do yet.
*/
func decideRelease(incident *v1alpha1.Incident) (releaseStep, string) {
	conditions := incident.Status.Conditions
	remediated := v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRemediated)

	var request string
	if revalidation := incident.Status.Revalidation; revalidation != nil {
		request = revalidation.Request
	}

	switch v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRevalidated) {
	case v1alpha1.ReasonSucceeded:
		return releaseNow, "The failures of the node are resolved, and its revalidation succeeded"
	case v1alpha1.ReasonInProgress:
		return releasePause, fmt.Sprintf("The failures of the node are resolved: the quarantine waits for the "+
			"ValidationRequest %s", request)
	case "", v1alpha1.ReasonCancelled:
		// No revalidation yet, or one that the end of an earlier quarantine cancelled: it runs again.
	default:
		return releaseHold, fmt.Sprintf("The node failed its revalidation in the ValidationRequest %s: the quarantine "+
			"holds", request)
	}

	switch remediated {
	case "":
		return releaseNow, "The failures of the node are resolved, and the node had no remediation to revalidate"
	case v1alpha1.ReasonPending, v1alpha1.ReasonInProgress:
		return releasePause, "The failures of the node are resolved: the quarantine waits for the end of the " +
			"remediation, and for the revalidation of the node"
	default:
		return releasePause, "The failures of the node are resolved: the quarantine waits for the revalidation of the " +
			"node"
	}
}

// releaseResolved runs step 3 of a pass for a resolved Incident whose quarantine holds: it lifts the quarantine, or
// records why it waits (releaseClearedFaults of fault-quarantine). As at the start of a quarantine, the Node comes first
// and the record second, in one write. The record of a release removes the quarantine section, and sets the condition
// Quarantined to False with the reason Unquarantined. A pass that finds no change to record writes nothing.
func (r *Reconciler) releaseResolved(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node) error {
	logger := klog.FromContext(ctx)

	step, message := decideRelease(incident)

	switch step {
	case releasePause:
		return r.recordQuarantineCondition(ctx, incident, metav1.ConditionFalse, v1alpha1.ReasonPaused, message)
	case releaseHold:
		return r.recordQuarantineCondition(ctx, incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded, message)
	}

	if q := incident.Status.Quarantine; q != nil {
		err := r.nodes.UpdateNode(WithNodeUID(ctx, node.UID), node.Name, func(n *v1.Node) error {
			return unquarantineNode(ctx, n, q)
		})
		if err != nil {
			return fmt.Errorf("failed to release node %s: %w", node.Name, err)
		}
	}

	condition := quarantineCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined, message)
	if err := r.store.RecordQuarantine(ctx, incident, nil, condition); err != nil {
		return fmt.Errorf("failed to record the release of node %s: %w", node.Name, err)
	}

	logger.Info("Unquarantined node", "node", node.Name, "message", message)

	return nil
}

// recordQuarantineCondition records the condition Quarantined with the quarantine section as it is, when the condition
// changes.
func (r *Reconciler) recordQuarantineCondition(ctx context.Context, incident *v1alpha1.Incident,
	status metav1.ConditionStatus, reason, message string) error {
	current := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)
	if current != nil && current.Status == status && current.Reason == reason && current.Message == message {
		return nil
	}

	condition := quarantineCondition(incident, status, reason, message)
	if err := r.store.RecordQuarantine(ctx, incident, incident.Status.Quarantine, condition); err != nil {
		return fmt.Errorf("failed to record the quarantine of node %s: %w", incident.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Recorded the quarantine", "node", incident.Name, "status", status,
		"reason", reason, "message", message)

	return nil
}

// released reports whether the quarantine of the Incident was lifted: Quarantined is False, with the reason
// Unquarantined.
func released(incident *v1alpha1.Incident) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)

	return condition != nil && condition.Status == metav1.ConditionFalse &&
		condition.Reason == v1alpha1.ReasonUnquarantined
}

// unquarantineNode removes from node what the quarantine q applied (UnQuarantineNodeAndRemoveAnnotations of the
// FaultQuarantineClient, with the parameters of prepareUncordonParams): the taints that the node did not have before
// the quarantine, the cordon when the node was not cordoned before, and the labels. With no hand-off, it also does what
// the scheduling gate release of the lifecycle-manager does after a validation (applySchedulingGateRelease). node is
// the Node of an UpdateNode mutator.
func unquarantineNode(ctx context.Context, node *v1.Node, q *v1alpha1.QuarantineStatus) error {
	taintsToBeRemoved, labelsToRemove, isUnCordon := prepareUncordonParams(q)

	if len(taintsToBeRemoved) > 0 {
		removeTaints(ctx, node, taintsToBeRemoved, node.Name)
	}

	if isUnCordon {
		handleUncordon(ctx, node, node.Name)
	}

	removeLabels(ctx, node, labelsToRemove, node.Name)

	return nil
}

// prepareUncordonParams returns what the release removes from the Node: the taints of the quarantine that were not
// pre-existing, the keys of its labels, and whether it uncordons the node, which it does when the quarantine cordoned
// it and the node was not cordoned before.
func prepareUncordonParams(q *v1alpha1.QuarantineStatus) (taintsToBeRemoved []v1alpha1.AppliedTaint,
	labelsToRemove []string, isUnCordon bool) {
	for _, t := range q.Taints {
		if !t.PreExisting {
			taintsToBeRemoved = append(taintsToBeRemoved, t)
		}
	}

	for _, label := range q.Labels {
		if label.Key != "" {
			labelsToRemove = append(labelsToRemove, label.Key)
		}
	}

	return taintsToBeRemoved, labelsToRemove, q.Cordoned && !q.CordonPreExisting
}

func removeTaints(ctx context.Context, node *v1.Node, taints []v1alpha1.AppliedTaint, nodename string) {
	logger := klog.FromContext(ctx)

	taintsAlreadyPresentOnNodeMap := map[v1alpha1.AppliedTaint]bool{}
	for _, taint := range node.Spec.Taints {
		taintsAlreadyPresentOnNodeMap[v1alpha1.AppliedTaint{Key: taint.Key, Value: taint.Value, Effect: taint.Effect}] =
			true
	}

	taintsToActuallyRemove := []v1alpha1.AppliedTaint{}

	for _, taintConfig := range taints {
		key := v1alpha1.AppliedTaint{
			Key:    taintConfig.Key,
			Value:  taintConfig.Value,
			Effect: taintConfig.Effect,
		}

		found := taintsAlreadyPresentOnNodeMap[key]
		if !found {
			logger.V(2).Info("Node already does not have the taint", "node", nodename, "taint", taintConfig)
		} else {
			taintsToActuallyRemove = append(taintsToActuallyRemove, key)
		}
	}

	if len(taintsToActuallyRemove) == 0 {
		return
	}

	logger.V(2).Info("Untainting node", "node", nodename, "taints", taintsToActuallyRemove)

	removeNodeTaints(node, taintsToActuallyRemove)
}

func removeNodeTaints(node *v1.Node, taintsToRemove []v1alpha1.AppliedTaint) {
	taintsToRemoveMap := make(map[v1alpha1.AppliedTaint]bool, len(taintsToRemove))
	for _, taint := range taintsToRemove {
		taintsToRemoveMap[taint] = true
	}

	newTaints := make([]v1.Taint, 0, len(node.Spec.Taints))

	for _, taint := range node.Spec.Taints {
		if !taintsToRemoveMap[v1alpha1.AppliedTaint{Key: taint.Key, Value: taint.Value, Effect: taint.Effect}] {
			newTaints = append(newTaints, taint)
		}
	}

	node.Spec.Taints = newTaints
}

func handleUncordon(ctx context.Context, node *v1.Node, nodename string) {
	klog.FromContext(ctx).V(2).Info("Uncordoning node", "node", nodename)

	node.Spec.Unschedulable = false
}

func removeLabels(ctx context.Context, node *v1.Node, labelKeys []string, nodename string) {
	if len(labelKeys) == 0 {
		return
	}

	for _, labelKey := range labelKeys {
		klog.FromContext(ctx).V(2).Info("Removing label key from node", "key", labelKey, "node", nodename)
		delete(node.Labels, labelKey)
	}
}
