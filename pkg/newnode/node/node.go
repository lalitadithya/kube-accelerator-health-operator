package node

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
)

// GatedNodeOfSlice returns a map of a ResourceSlice of one node to the request of its Node, when it has the gate taint.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: resourceSliceToNode
func GatedNodeOfSlice(reader client.Reader, gate *corev1.Taint) handler.MapFunc {
	return func(ctx context.Context, obj client.Object) []reconcile.Request {
		nodeName := healthcache.ResourceSliceNodeName(obj)
		if len(nodeName) == 0 {
			return nil
		}

		var node corev1.Node
		if err := reader.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
			if !apierrors.IsNotFound(err) {
				logger := klog.FromContext(ctx)
				logger.Error(err, "Failed to read the Node of a ResourceSlice", "node", nodeName, "resourceSlice", obj.GetName())
			}

			return nil
		}

		if !HasTaint(&node, gate) {
			return nil
		}

		return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: nodeName}}}
	}
}

// HasTaint reports whether the node has a taint with the key, the value and the effect of gate, which is not nil.
func HasTaint(node *corev1.Node, gate *corev1.Taint) bool {
	if gate == nil {
		return false
	}

	for _, taint := range node.Spec.Taints {
		if TaintMatches(taint, gate) {
			return true
		}
	}

	return false
}

// TaintMatches reports whether the taint has the key, the value and the effect of gate.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: taintMatches
func TaintMatches(taint corev1.Taint, gate *corev1.Taint) bool {
	return taint.Key == gate.Key && taint.Value == gate.Value && taint.Effect == gate.Effect
}

// ValidatedCondition returns the condition NewNodeValidated of the node, or nil.
func ValidatedCondition(node *corev1.Node) *corev1.NodeCondition {
	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == incidentv1alpha1.NodeConditionNewNodeValidated {
			return &node.Status.Conditions[i]
		}
	}

	return nil
}

// ConditionMessage returns the message of NewNodeValidated for the ValidationRequest name: its name first, then detail.
func ConditionMessage(validationRequestName, detail string) string {
	return fmt.Sprintf("%s%s: %s", ConditionMessagePrefix, validationRequestName, detail)
}
