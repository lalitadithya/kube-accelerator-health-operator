package controller

// This file cancels a quarantine that someone else ended. It ports step 1 of the pass of fault-quarantine in Kubernetes
// mode (cancelSession in nodestore_loop.go) and DetectManualChange. The record of the cancel sets the condition
// Quarantined to False with the reason Cancelled, and removes the quarantine section. The stages after the quarantine
// then stop, because the quarantine no longer holds the node.

import (
	"context"
	"fmt"
	"slices"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The results of nodeGone.
const (
	nodeDeleted  = "deleted"
	nodeReplaced = "replaced"
)

// manualChange returns how someone else ended the quarantine of the Incident, as quarantineLost does. It returns ""
// when the quarantine does not hold. It does not check a quarantine that this pass releases: the release uncordons the
// node itself, and the pass can read the Incident from before the record of the release.
func (r *Reconciler) manualChange(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node) (string, error) {
	if !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return "", nil
	}

	if v1alpha1.IncidentResolved(&incident.Spec) {
		step, _, err := r.decideRelease(ctx, incident, node)
		if err != nil {
			return "", err
		}

		if step == releaseNow {
			return "", nil
		}
	}

	return quarantineLost(node, incident.Status.Quarantine), nil
}

// nodeGone returns how the Node of a quarantine that holds is gone: nodeDeleted when no Node has the name of the
// Incident, or nodeReplaced when the Node has another UID than the recorded one. Else it returns "". node is nil when
// neither the cache nor the API server has the Node.
func nodeGone(incident *v1alpha1.Incident, node *v1.Node) string {
	if !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return ""
	}

	if node == nil {
		return nodeDeleted
	}

	if q := incident.Status.Quarantine; q != nil && q.NodeUID != "" && q.NodeUID != node.UID {
		return nodeReplaced
	}

	return ""
}

// endForDeletedNode records the end of a quarantine whose Node is gone: the condition Quarantined False with the
// reason NodeDeleted, and no quarantine section. It changes no Node, because a new Node with the name is another node.
// The other stages then stop, and delete their requests.
func (r *Reconciler) endForDeletedNode(ctx context.Context, incident *v1alpha1.Incident, gone string) error {
	message := "The Node of the quarantine was deleted: the quarantine ends"
	if gone == nodeReplaced {
		message = "Someone created a new Node with the name of the node: the quarantine ends with no change to the new Node"
	}

	condition := quarantineCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonNodeDeleted, message)
	if err := r.store.RecordQuarantine(ctx, incident, nil, condition); err != nil {
		return fmt.Errorf("failed to record the end of the quarantine of node %s: %w", incident.Name, err)
	}

	klog.FromContext(ctx).Info("Ended the quarantine of a deleted Node", "node", incident.Name, "gone", gone)

	return nil
}

// quarantineLost reports how someone else ended the quarantine on node. It returns "cordon" when the quarantine
// cordoned the node and the Node has no cordon. It returns "taint" when the Node lacks the key and the effect of a
// taint of the quarantine. Else it returns "". It ports DetectManualChange of fault-quarantine.
func quarantineLost(node *v1.Node, quarantine *v1alpha1.QuarantineStatus) string {
	if quarantine == nil {
		return ""
	}

	if quarantine.Cordoned && !node.Spec.Unschedulable {
		return "cordon"
	}

	for _, want := range quarantine.Taints {
		if !slices.ContainsFunc(node.Spec.Taints, func(t v1.Taint) bool {
			return t.Key == want.Key && t.Effect == want.Effect
		}) {
			return "taint"
		}
	}

	return ""
}

// cancelQuarantine records the end of a quarantine that someone else ended: the condition Quarantined False with the
// reason Cancelled, and no quarantine section. It does not change the Node, so the taints and the labels that are left
// stay. It ports cancelSession of fault-quarantine.
func (r *Reconciler) cancelQuarantine(ctx context.Context, incident *v1alpha1.Incident, lost string) error {
	message := "Someone else uncordoned the node: the quarantine is cancelled"
	if lost == "taint" {
		message = "Someone else removed a taint of the quarantine from the node: the quarantine is cancelled"
	}

	condition := quarantineCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonCancelled, message)
	if err := r.store.RecordQuarantine(ctx, incident, nil, condition); err != nil {
		return fmt.Errorf("failed to record the cancel of the quarantine of node %s: %w", incident.Name, err)
	}

	klog.FromContext(ctx).Info("Cancelled the quarantine that someone else ended", "node", incident.Name, "lost", lost)

	return nil
}

// requestsInFlight reports whether someone deleted the Node of the quarantine, and the remediation stage has not
// recorded the end of its requests yet: a remediation that is Pending or InProgress, or a revalidation that is
// InProgress. The remediation stage deletes the requests before it records their end. Thus a new Node with the name
// gets no action and no test of the deleted Node.
func requestsInFlight(incident *v1alpha1.Incident) bool {
	conditions := incident.Status.Conditions
	if !v1alpha1.NodeDeleted(conditions) {
		return false
	}

	switch v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRemediated) {
	case v1alpha1.ReasonPending, v1alpha1.ReasonInProgress:
		return true
	}

	return v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRevalidated) == v1alpha1.ReasonInProgress
}

// ended reports whether the quarantine of the Incident ended before its release: the condition Quarantined is False
// with the reason Cancelled or NodeDeleted.
func ended(incident *v1alpha1.Incident) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)

	return condition != nil && condition.Status == metav1.ConditionFalse &&
		(condition.Reason == v1alpha1.ReasonCancelled || condition.Reason == v1alpha1.ReasonNodeDeleted)
}

// lostTaint reports whether newNode lacks the key and the effect of a taint of oldNode.
func lostTaint(oldNode, newNode *v1.Node) bool {
	return slices.ContainsFunc(oldNode.Spec.Taints, func(old v1.Taint) bool {
		return !slices.ContainsFunc(newNode.Spec.Taints, func(t v1.Taint) bool {
			return t.Key == old.Key && t.Effect == old.Effect
		})
	})
}
