package controller

// This file is the cancel of a quarantine that someone else ended: step 1 of the pass of fault-quarantine in
// Kubernetes mode (cancelSession in nodestore_loop.go), with DetectManualChange of its node informer. When someone
// uncordons the node, or removes a taint of the quarantine, fault-quarantine ends the session as Cancelled and removes
// its annotations, so the taints and the rule labels that are left stay. Here the status of the Incident replaces the
// annotations: the record of the cancel sets the condition Quarantined to False with the reason Cancelled, and removes
// the quarantine section. The stages after the quarantine stop, because the quarantine no longer holds the node.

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

// manualChange returns how someone else ended the quarantine that holds the node of the Incident: "cordon" or "taint"
// (see quarantineLost), or "" when the Node still has the quarantine. A quarantine that the stage releases in this
// pass is not checked: the release uncordons the node itself, and a pass can read the Incident from before the record
// of the release.
func manualChange(incident *v1alpha1.Incident, node *v1.Node) string {
	if !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return ""
	}

	if v1alpha1.IncidentResolved(&incident.Spec) {
		if step, _ := decideRelease(incident); step == releaseNow {
			return ""
		}
	}

	return quarantineLost(node, incident.Status.Quarantine)
}

// quarantineLost applies the rule with which fault-quarantine cancels a session at an uncordon or an untaint by someone
// else (DetectManualChange of fault-quarantine). It returns "cordon" when the quarantine of the Incident cordoned the
// node and the Node is not cordoned. It returns "taint" when the Node lacks a taint of the quarantine, with its key and
// its effect. Else it returns "".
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

// cancelQuarantine records the end of a quarantine that someone else ended (cancelSession of fault-quarantine): the
// condition Quarantined False with the reason Cancelled, and no quarantine section. It does not change the Node: the
// taints and the labels of the quarantine that are left stay, as fault-quarantine leaves them.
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

// cancelled reports whether someone else ended the quarantine of the Incident: Quarantined is False, with the reason
// Cancelled.
func cancelled(incident *v1alpha1.Incident) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)

	return condition != nil && condition.Status == metav1.ConditionFalse &&
		condition.Reason == v1alpha1.ReasonCancelled
}

// lostTaint reports whether newNode lacks a taint of oldNode, with its key and its effect.
func lostTaint(oldNode, newNode *v1.Node) bool {
	return slices.ContainsFunc(oldNode.Spec.Taints, func(old v1.Taint) bool {
		return !slices.ContainsFunc(newNode.Spec.Taints, func(t v1.Taint) bool {
			return t.Key == old.Key && t.Effect == old.Effect
		})
	})
}
