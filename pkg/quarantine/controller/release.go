package controller

// This file releases the quarantine of a resolved Incident, and of a deleted Incident. It ports step 3 of the pass of
// fault-quarantine in Kubernetes mode (releaseClearedFaults in nodestore_loop.go), with performUncordon and
// prepareUncordonParams. In NVSentinel, the lifecycle-manager lifts the quarantine of a node after its validation. Here
// the quarantine stage lifts it, when the condition Revalidated of the revalidation stage allows it. The stage reads no
// ValidationRequest.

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
	// releaseHold keeps the quarantine of a node that failed its validation: the condition Quarantined stays True.
	releaseHold
)

// incidentDeleted is the message of the condition Quarantined after the deletion step.
const incidentDeleted = "The Incident is deleted: the stage lifted the quarantine"

// decideRelease decides the release of the quarantine of a resolved Incident from the condition Revalidated, which the
// revalidation stage records:
//   - Succeeded or Stopped: the release comes now.
//   - Failed: the quarantine holds the node until someone deletes the Incident. Step 1 applies the quarantine again
//     when someone else removes a part of it.
//   - No condition yet, InProgress or Cancelled: the release waits.
//
// It also returns the message of the condition Quarantined. The message names the ValidationRequest of the
// revalidation section, when the section has one.
func decideRelease(incident *v1alpha1.Incident) (releaseStep, string) {
	var request string
	if revalidation := incident.Status.Revalidation; revalidation != nil {
		request = revalidation.Request
	}

	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRevalidated) {
	case v1alpha1.ReasonSucceeded:
		return releaseNow, "The failures of the node are resolved, and the node passed its validation"
	case v1alpha1.ReasonStopped:
		return releaseNow, "The failures of the node are resolved, and the node gets no validation"
	case v1alpha1.ReasonFailed:
		message := "The node failed its validation"
		if request != "" {
			message += " in the ValidationRequest " + request
		}

		return releaseHold, message + ": the quarantine holds until someone deletes the Incident"
	case v1alpha1.ReasonInProgress:
		if request != "" {
			return releasePause, "The failures of the node are resolved: the quarantine waits for the " +
				"ValidationRequest " + request
		}

		fallthrough
	default:
		return releasePause, "The failures of the node are resolved: the quarantine waits for the validation of " +
			"the node"
	}
}

// releaseResolved runs step 3 of a pass for a resolved Incident whose quarantine holds. It lifts the quarantine with
// release, or records why the quarantine waits. It ports releaseClearedFaults of fault-quarantine.
func (r *Reconciler) releaseResolved(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node) error {
	step, message := decideRelease(incident)

	switch step {
	case releasePause:
		return r.recordQuarantineCondition(ctx, incident, metav1.ConditionFalse, v1alpha1.ReasonPaused, message)
	case releaseHold:
		return r.recordQuarantineCondition(ctx, incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded, message)
	case releaseNow:
		// The code after the switch lifts the quarantine.
	}

	return r.release(ctx, incident, node, message)
}

// releaseDeleted is the deletion step of a pass. It lifts the quarantine of a deleted Incident with release, whatever
// the failures and the condition Revalidated say. The record of the release comes before the removal of the
// finalizer, so the other stages see the end of the quarantine and stop. The next pass removes the finalizer. With no
// quarantine that holds, or with no Node, the step removes the finalizer at once.
//
// The circuit breakers do not stop the deletion step, and it counts nothing for them, as for a repair. The deletion is
// an action on the Incident, the source of truth, and the step applies it to the Node.
func (r *Reconciler) releaseDeleted(ctx context.Context, incident *v1alpha1.Incident) error {
	if !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return r.dropFinalizer(ctx, incident)
	}

	node, _, err := r.nodeForPass(ctx, incident.Name)
	if err != nil {
		return err
	}

	if node == nil {
		return r.dropFinalizer(ctx, incident)
	}

	return r.release(ctx, incident, node, incidentDeleted)
}

// release lifts the quarantine of the Incident from node, and keeps the cordon and the taints that the node had before
// the quarantine. It updates the Node first, and then records the release: the condition Quarantined False with the
// reason Unquarantined and message, and no quarantine section.
func (r *Reconciler) release(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node, message string) error {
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

	klog.FromContext(ctx).Info("Unquarantined node", "node", node.Name, "message", message)

	return nil
}

// recordQuarantineCondition records the condition Quarantined, and keeps the quarantine section. It writes nothing
// when the condition does not change.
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

// released reports whether the stage released the quarantine of the Incident: the condition Quarantined is False with
// the reason Unquarantined.
func released(incident *v1alpha1.Incident) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)

	return condition != nil && condition.Status == metav1.ConditionFalse &&
		condition.Reason == v1alpha1.ReasonUnquarantined
}

// unquarantineNode removes from node what the quarantine q applied: its labels, and the taints and the cordon that the
// node did not have before. node is the Node of an UpdateNode mutator. It ports UnQuarantineNodeAndRemoveAnnotations
// of fault-quarantine.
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
