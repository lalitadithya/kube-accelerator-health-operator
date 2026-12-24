package nodequarantine

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Apply adds to node, in place, the taints, the cordon and the labels of plan that node lacks, and returns them.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.QuarantineNode
func Apply(ctx context.Context, node *corev1.Node, plan *incidentv1alpha1.QuarantinePlan) []string {
	var added []string

	for i := range plan.Taints {
		if taint := &plan.Taints[i]; addTaint(ctx, node, taint) {
			added = append(added, fmt.Sprintf("taint %s=%s:%s", taint.Key, taint.Value, taint.Effect))
		}
	}

	if plan.Cordon != nil && !node.Spec.Unschedulable {
		node.Spec.Unschedulable = true

		added = append(added, "cordon")
	}

	for i := range plan.Labels {
		if label := &plan.Labels[i]; addLabel(node, label) {
			added = append(added, fmt.Sprintf("label %s=%s", label.Key, label.Value))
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

// Lift removes from node, in place, the taints, the cordon and the label keys of plan that node has, and returns them.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.UnQuarantineNodeAndRemoveAnnotations
func Lift(node *corev1.Node, plan *incidentv1alpha1.QuarantinePlan) []string {
	var lifted []string

	for _, taint := range plan.Taints {
		taintsBefore := len(node.Spec.Taints)
		node.Spec.Taints = slices.DeleteFunc(node.Spec.Taints, func(onNode corev1.Taint) bool {
			return onNode.Key == taint.Key && onNode.Effect == taint.Effect && onNode.Value == taint.Value
		})

		if len(node.Spec.Taints) < taintsBefore {
			lifted = append(lifted, fmt.Sprintf("taint %s=%s:%s", taint.Key, taint.Value, taint.Effect))
		}
	}

	if plan.Cordon != nil && node.Spec.Unschedulable {
		node.Spec.Unschedulable = false

		lifted = append(lifted, "cordon")
	}

	for _, label := range plan.Labels {
		if _, found := node.Labels[label.Key]; found {
			delete(node.Labels, label.Key)
			lifted = append(lifted, "label "+label.Key)
		}
	}

	return lifted
}
