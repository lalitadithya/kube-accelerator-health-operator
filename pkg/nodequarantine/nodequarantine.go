package nodequarantine

import (
	"context"
	"fmt"
	"maps"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Apply applies the taints, the cordon and the labels of the quarantine q to node, in place.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.QuarantineNode
func Apply(ctx context.Context, node *v1.Node, q *v1alpha1.QuarantineStatus) error {
	if len(q.Taints) > 0 {
		if err := applyTaints(ctx, node, q.Taints, node.Name); err != nil {
			return fmt.Errorf("failed to apply taints to node %s: %w", node.Name, err)
		}
	}

	if q.Cordoned {
		handleCordon(ctx, node, node.Name)
	}

	if len(q.Labels) > 0 {
		labelsToApply := make(map[string]string, len(q.Labels))
		for _, label := range q.Labels {
			labelsToApply[label.Key] = label.Value
		}

		applyLabels(ctx, node, labelsToApply, node.Name)
	}

	return nil
}

// taintIdentity identifies a taint of a Node by its key and its effect.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: taintIdentity
type taintIdentity struct {
	// key is the key of the taint.
	key string
	// effect is the effect of the taint.
	effect string
}

// applyTaints adds the taints to node, and removes the duplicates of a key and an effect from node.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.applyTaints
func applyTaints(
	ctx context.Context, node *v1.Node, taints []v1alpha1.AppliedTaint, nodename string,
) error {
	logger := klog.FromContext(ctx)

	existingTaints := make(map[taintIdentity]int, len(node.Spec.Taints))

	uniqueTaints := node.Spec.Taints[:0]
	for _, taint := range node.Spec.Taints {
		identity := taintIdentity{key: taint.Key, effect: string(taint.Effect)}
		if _, exists := existingTaints[identity]; exists {
			continue
		}

		existingTaints[identity] = len(uniqueTaints)
		uniqueTaints = append(uniqueTaints, taint)
	}

	node.Spec.Taints = uniqueTaints

	for _, taintConfig := range taints {
		identity := taintIdentity{key: taintConfig.Key, effect: string(taintConfig.Effect)}
		if index, exists := existingTaints[identity]; exists {
			if node.Spec.Taints[index].Value != taintConfig.Value {
				logger.V(2).Info("Updating node taint", "node", nodename, "taintConfig", taintConfig)
				node.Spec.Taints[index].Value = taintConfig.Value
			}

			continue
		}

		logger.V(2).Info("Tainting node", "node", nodename, "taintConfig", taintConfig)

		existingTaints[identity] = len(node.Spec.Taints)
		node.Spec.Taints = append(node.Spec.Taints, v1.Taint{
			Key:    taintConfig.Key,
			Value:  taintConfig.Value,
			Effect: taintConfig.Effect,
		})
	}

	return nil
}

// handleCordon cordons node, and keeps a cordon that node already has.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.handleCordon
func handleCordon(ctx context.Context, node *v1.Node, nodename string) {
	logger := klog.FromContext(ctx)

	if node.Spec.Unschedulable {
		logger.V(4).Info("Node already cordoned; preserving cordon while applying updates", "node", nodename)

		return
	}

	logger.V(2).Info("Cordoning node", "node", nodename)

	node.Spec.Unschedulable = true
}

// applyLabels sets the labels on node.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.applyLabels
func applyLabels(
	ctx context.Context, node *v1.Node, labels map[string]string, nodename string,
) {
	if node.Labels == nil {
		node.Labels = make(map[string]string)
	}

	klog.FromContext(ctx).V(4).Info("Adding labels on node", "node", nodename)

	maps.Copy(node.Labels, labels)
}
