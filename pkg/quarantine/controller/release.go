package controller

// This file releases the quarantine of a resolved Incident, and of a deleted Incident. In NVSentinel, the
// lifecycle-manager lifts the quarantine of a node after its validation. Here the quarantine stage lifts it, when the
// condition Revalidated of the revalidation stage allows it. The stage reads no ValidationRequest. Step 2 decides the
// release (decideRelease), and step 4 lifts it from the Node (unquarantine).

import (
	"context"
	"fmt"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// releaseStep is what the release does with the quarantine of a resolved Incident.
type releaseStep int

const (
	// releaseNow lifts the quarantine.
	releaseNow releaseStep = iota
	// releasePause keeps the quarantine until the node completes its validation: the condition Quarantined is False,
	// with the reason Paused.
	releasePause
	// releaseHold keeps the quarantine of a node that did not pass its validation, also after a remediation that
	// failed: the condition Quarantined stays True.
	releaseHold
)

// incidentDeleted is the message of the condition Quarantined after the release of a deleted Incident.
const incidentDeleted = "The Incident is deleted: the stage lifted the quarantine"

// decideRelease decides the release of the quarantine of a resolved Incident from the condition Revalidated, which the
// revalidation stage records. No other path releases the node of an Incident that exists:
//   - Succeeded, or Skipped (the failures were resolved before their repair): the release comes now.
//   - Failed: the node failed its tests, or its remediation failed. The quarantine holds the node until someone
//     deletes the Incident. Step 4 applies the quarantine again when someone else removes a part of it.
//   - No condition yet, InProgress, or a condition with an older generation than the Incident: the release waits.
//     The revalidation stage did not decide on the current spec yet, and its record queues the next pass.
//
// It also returns the message of the condition Quarantined. The condition Revalidated names the ValidationRequest.
func decideRelease(incident *v1alpha1.Incident) (releaseStep, string) {
	reason := v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRevalidated)
	if !stage.CaughtUp(incident, v1alpha1.ConditionRevalidated) {
		reason = ""
	}

	switch reason {
	case v1alpha1.ReasonSucceeded:
		return releaseNow, "The failures of the node are resolved, and the node passed its validation"
	case v1alpha1.ReasonSkipped:
		return releaseNow, "The failures of the node were resolved before their repair: the node gets no validation"
	case v1alpha1.ReasonFailed:
		return releaseHold, "The node did not pass its validation (Revalidated is Failed): the quarantine holds " +
			"until someone deletes the Incident"
	default:
		return releasePause, "The failures of the node are resolved: the quarantine waits for the validation of " +
			"the node"
	}
}

// heldCondition returns the condition Quarantined of a quarantine that holds and does not change. That is the pause or
// the hold of a resolved Incident (see decideRelease), or the resume of a pause when a failure opens again. For a
// repair, it is the current condition. It also reports whether the circuit breakers stop the condition. They stop a
// pause, a hold and a resume, as releaseClearedFaults of fault-quarantine does, and never a repair.
func heldCondition(incident *v1alpha1.Incident) (metav1.Condition, bool) {
	conditions := incident.Status.Conditions

	if v1alpha1.IncidentResolved(&incident.Spec) {
		step, message := decideRelease(incident)
		if step == releaseHold {
			return quarantineCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded, message), true
		}

		return quarantineCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonPaused, message), true
	}

	if meta.IsStatusConditionFalse(conditions, v1alpha1.ConditionQuarantined) {
		return quarantineCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"A failure of the node is open again: the quarantine holds"), true
	}

	return *meta.FindStatusCondition(conditions, v1alpha1.ConditionQuarantined), false
}

// unquarantine lifts the quarantine q from node, and keeps the cordon and the taints that the node had before the
// quarantine. A nil q lifts nothing.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.releaseClearedFaults
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.performUncordon
func (r *Reconciler) unquarantine(ctx context.Context, node *v1.Node, q *v1alpha1.QuarantineStatus) error {
	if q == nil {
		return nil
	}

	err := r.nodes.UpdateNode(ctx, node.Name, recordedLabels(q), func(n *v1.Node) error {
		return unquarantineNode(ctx, n, q)
	})
	if err != nil {
		return fmt.Errorf("failed to release node %s: %w", node.Name, err)
	}

	return nil
}

// released reports whether the stage released the quarantine of the Incident: the condition Quarantined is False with
// the reason Unquarantined.
func released(incident *v1alpha1.Incident) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)

	return condition != nil && condition.Status == metav1.ConditionFalse &&
		condition.Reason == v1alpha1.ReasonUnquarantined
}

// unquarantineNode removes from node what the quarantine q applied: its labels, and the taints and the cordon that the
// node did not have before. node is the Node of an UpdateNode mutator. It removes no annotation, because the status of
// the Incident holds the record.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.UnQuarantineNodeAndRemoveAnnotations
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

// prepareUncordonParams returns what the release removes from the Node: the taints of q without PreExisting, the keys
// of the labels of q, and whether to uncordon the node. The release uncordons a node that q cordoned and that had no
// cordon before.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.prepareUncordonParams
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

// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.removeTaints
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

// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.removeNodeTaints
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

// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.handleUncordon
func handleUncordon(ctx context.Context, node *v1.Node, nodename string) {
	klog.FromContext(ctx).V(2).Info("Uncordoning node", "node", nodename)

	node.Spec.Unschedulable = false
}

// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.removeLabels
func removeLabels(ctx context.Context, node *v1.Node, labelKeys []string, nodename string) {
	if len(labelKeys) == 0 {
		return
	}

	for _, labelKey := range labelKeys {
		klog.FromContext(ctx).V(2).Info("Removing label key from node", "key", labelKey, "node", nodename)
		delete(node.Labels, labelKey)
	}
}
