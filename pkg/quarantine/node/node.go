package node

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Parts are the parts of a quarantine plan that Apply added to a Node, or that Lift removed from it.
type Parts struct {
	// Taints are the taints, as key=value:effect.
	Taints []string `json:"taints,omitempty"`
	// Cordon tells that the parts hold the cordon.
	Cordon bool `json:"cordon,omitempty"`
	// Labels are the labels, as key=value for Apply, and as the key for Lift.
	Labels []string `json:"labels,omitempty"`
}

// Cordons reports whether plan has an enabled cordon.
func Cordons(plan *incidentv1alpha1.QuarantinePlan) bool {
	return plan.Cordon != nil && plan.Cordon.Enabled
}

// Empty reports whether parts holds no part.
func (p Parts) Empty() bool {
	return len(p.Taints) == 0 && !p.Cordon && len(p.Labels) == 0
}

// Apply adds to node, in place, the taints, the cordon and the labels of plan that node lacks, and returns them.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.QuarantineNode
func Apply(ctx context.Context, node *corev1.Node, plan *incidentv1alpha1.QuarantinePlan) Parts {
	var added Parts

	for i := range plan.Taints {
		if taint := &plan.Taints[i]; addTaint(ctx, node, taint) {
			added.Taints = append(added.Taints, fmt.Sprintf("%s=%s:%s", taint.Key, taint.Value, taint.Effect))
		}
	}

	addsCordon := Cordons(plan) && !node.Spec.Unschedulable
	if addsCordon {
		node.Spec.Unschedulable = true
		added.Cordon = true
	}

	for i := range plan.Labels {
		if label := &plan.Labels[i]; addLabel(node, label) {
			added.Labels = append(added.Labels, label.Key+"="+label.Value)
		}
	}

	return added
}

// addTaint adds taint to node, unless node has a taint with its key and its effect; it reports whether it added it.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.applyTaints
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: reconcileTaintsWithNode
func addTaint(ctx context.Context, node *corev1.Node, taint *incidentv1alpha1.QuarantineTaint) bool {
	for _, onNode := range node.Spec.Taints {
		if onNode.Key != taint.Key || onNode.Effect != taint.Effect {
			continue
		}

		if onNode.Value != taint.Value {
			klog.FromContext(ctx).Info("Skipping rule taint because the node has the same taint key with another value",
				"node", node.Name,
				"taint", taint,
				"nodeTaintValue", onNode.Value)
		}

		return false
	}

	node.Spec.Taints = append(node.Spec.Taints, corev1.Taint{
		Key:    taint.Key,
		Value:  taint.Value,
		Effect: taint.Effect,
	})

	return true
}

// addLabel sets label on node, and reports whether node lacked the label or had another value.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.applyLabels
func addLabel(node *corev1.Node, label *incidentv1alpha1.QuarantineLabel) bool {
	if valueOnNode, found := node.Labels[label.Key]; found && valueOnNode == label.Value {
		return false
	}

	if node.Labels == nil {
		node.Labels = make(map[string]string)
	}

	node.Labels[label.Key] = label.Value

	return true
}

// Lift removes from node, in place, the taints, the enabled cordon and the labels of plan, and returns what it removed.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.UnQuarantineNodeAndRemoveAnnotations
func Lift(node *corev1.Node, plan *incidentv1alpha1.QuarantinePlan) Parts {
	return Parts{
		Taints: liftTaints(node, plan.Taints),
		Cordon: liftCordon(node, plan),
		Labels: liftLabels(node, plan.Labels),
	}
}

// liftTaints removes from node each of taints with its key, effect and value, and returns the removed ones.
func liftTaints(node *corev1.Node, taints []incidentv1alpha1.QuarantineTaint) []string {
	var lifted []string

	for _, taint := range taints {
		taintsBefore := len(node.Spec.Taints)
		node.Spec.Taints = slices.DeleteFunc(node.Spec.Taints, func(onNode corev1.Taint) bool {
			return onNode.Key == taint.Key && onNode.Effect == taint.Effect && onNode.Value == taint.Value
		})

		if len(node.Spec.Taints) < taintsBefore {
			lifted = append(lifted, fmt.Sprintf("%s=%s:%s", taint.Key, taint.Value, taint.Effect))
		}
	}

	return lifted
}

// liftCordon removes the cordon of node for a plan with an enabled cordon, and reports whether node had it.
func liftCordon(node *corev1.Node, plan *incidentv1alpha1.QuarantinePlan) bool {
	liftsCordon := Cordons(plan) && node.Spec.Unschedulable
	if !liftsCordon {
		return false
	}

	node.Spec.Unschedulable = false

	return true
}

// liftLabels removes from node each label key of labels, and returns the removed keys.
func liftLabels(node *corev1.Node, labels []incidentv1alpha1.QuarantineLabel) []string {
	var lifted []string

	for _, label := range labels {
		if _, found := node.Labels[label.Key]; found {
			delete(node.Labels, label.Key)
			lifted = append(lifted, label.Key)
		}
	}

	return lifted
}
