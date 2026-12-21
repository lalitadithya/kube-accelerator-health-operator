package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// apply moves from oldPlan to newPlan on the cached Node; true: a de-escalation holds the stored plan for remediation.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.runSteps2And3
func (r *Reconciler) apply(ctx context.Context, incident *v1alpha1.Incident,
	oldPlan, newPlan *v1alpha1.QuarantinePlan) (metav1.Condition, bool, error) {
	if err := r.checkLabelKeys(oldPlan, newPlan); err != nil {
		return metav1.Condition{}, false, err
	}

	if oldPlan != nil && stage.TypeRank(newPlan.Type) < stage.TypeRank(oldPlan.Type) {
		if condition, hold, err := holdForRemediation(incident); hold || err != nil {
			return condition, true, err
		}
	}

	name := v1alpha1.NodeName(&incident.Spec)

	node := &corev1.Node{}
	if err := r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return metav1.Condition{}, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	if newPlan.Operation == v1alpha1.QuarantineOperationUnquarantine {
		condition, err := r.release(ctx, incident, node, oldPlan, newPlan)

		return condition, false, err
	}

	condition, err := r.quarantine(ctx, incident, node, oldPlan, newPlan)

	return condition, false, err
}

// checkLabelKeys returns an error for a label of the plans whose key the Node cache does not keep.
func (r *Reconciler) checkLabelKeys(plans ...*v1alpha1.QuarantinePlan) error {
	for _, plan := range plans {
		if plan == nil {
			continue
		}

		for _, label := range plan.Labels {
			if !r.nodeKeys.KeepsLabel(label.Key) {
				return fmt.Errorf("the cache keeps no Node label %s of the quarantine plan, so the stage cannot "+
					"compare the plan with the Node", label.Key)
			}
		}
	}

	return nil
}

// holdForRemediation returns the condition of a quarantined node while Remediated is InProgress or Failed, and true.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.releaseClearedFaults
func holdForRemediation(incident *v1alpha1.Incident) (metav1.Condition, bool, error) {
	if !meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType) {
		return metav1.Condition{}, false, nil
	}

	switch reason := v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated); reason {
	case v1alpha1.ReasonInProgress:
		return quarantinedCondition(incident, reasonSucceeded, "Waiting for remediation"), true, nil
	case v1alpha1.ReasonFailed:
		return quarantinedCondition(incident, reasonSucceeded, "Holding the node: the remediation failed"), true, nil
	case "", v1alpha1.ReasonSucceeded:
		return metav1.Condition{}, false, nil
	default:
		return metav1.Condition{}, false, fmt.Errorf("the condition Remediated of node %s has the reason %s, which "+
			"the quarantine does not know", v1alpha1.NodeName(&incident.Spec), reason)
	}
}

// quarantine adds the parts of newPlan that the node lacks and lifts the parts that only oldPlan has, in one patch.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.startOnNode
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.recordCordonEventInCircuitBreaker
func (r *Reconciler) quarantine(ctx context.Context, incident *v1alpha1.Incident, node *corev1.Node,
	oldPlan, newPlan *v1alpha1.QuarantinePlan) (metav1.Condition, error) {
	quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)
	desired := node.DeepCopy()

	lifted := nodequarantine.Lift(desired, onlyIn(oldPlan, newPlan))
	missing := nodequarantine.Apply(ctx, desired, newPlan)

	if !quarantined && len(missing) > 0 {
		stop, err := r.breakerStops(ctx)
		if err != nil {
			return metav1.Condition{}, err
		}

		if stop {
			return quarantinedCondition(incident, reasonRunning, "Waiting for a circuit breaker"), nil
		}
	}

	repair := quarantined && equality.Semantic.DeepEqual(oldPlan, newPlan)
	if err := r.addMissing(ctx, node, desired, missing, lifted, repair); err != nil {
		return metav1.Condition{}, err
	}

	if !quarantined {
		for _, cb := range r.breakers {
			cb.AddCordonEvent(node.Name)
		}
	}

	return quarantinedCondition(incident, reasonSucceeded, "Quarantined"), nil
}

// onlyIn returns the parts of the Quarantine plan oldPlan that newPlan does not have, or nil for no such old plan.
func onlyIn(oldPlan, newPlan *v1alpha1.QuarantinePlan) *v1alpha1.QuarantinePlan {
	if oldPlan == nil || oldPlan.Operation != v1alpha1.QuarantineOperationQuarantine {
		return &v1alpha1.QuarantinePlan{}
	}

	parts := &v1alpha1.QuarantinePlan{Operation: oldPlan.Operation}
	if oldPlan.Cordon != nil && newPlan.Cordon == nil {
		parts.Cordon = &v1alpha1.Cordon{}
	}

	for _, taint := range oldPlan.Taints {
		if !slices.Contains(newPlan.Taints, taint) {
			parts.Taints = append(parts.Taints, taint)
		}
	}

	for _, label := range oldPlan.Labels {
		if !slices.ContainsFunc(newPlan.Labels, func(l v1alpha1.QuarantineLabel) bool { return l.Key == label.Key }) {
			parts.Labels = append(parts.Labels, label)
		}
	}

	return parts
}

// release lifts the parts of newPlan and of a Quarantine oldPlan from the node, on each pass until the delete.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.releaseClearedFaults
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.performUncordon
func (r *Reconciler) release(ctx context.Context, incident *v1alpha1.Incident, node *corev1.Node,
	oldPlan, newPlan *v1alpha1.QuarantinePlan) (metav1.Condition, error) {
	unquarantined := quarantinedCondition(incident, reasonUnquarantined, "Unquarantined")
	desired := node.DeepCopy()

	lifted := nodequarantine.Lift(desired, newPlan)
	if oldPlan != nil && oldPlan.Operation == v1alpha1.QuarantineOperationQuarantine {
		lifted = append(lifted, nodequarantine.Lift(desired, oldPlan)...)
	}

	if len(lifted) == 0 {
		if err := r.checkNodeVersion(ctx, node); err != nil {
			return metav1.Condition{}, fmt.Errorf("failed to release node %s with no part to lift: %w", node.Name, err)
		}

		return unquarantined, nil
	}

	if err := r.patchNode(ctx, node, desired); err != nil {
		return metav1.Condition{}, fmt.Errorf("failed to release node %s: %w", node.Name, err)
	}

	klog.FromContext(ctx).Info("Unquarantined node", "node", node.Name, "parts", lifted)

	return unquarantined, nil
}

// addMissing patches desired to node when it adds or lifts parts, and logs new parts, or counts a repair of the plan.
// NVSentinel: fault-quarantine/pkg/informer/node_informer.go: NodeInformer.DetectManualChange
func (r *Reconciler) addMissing(ctx context.Context, node, desired *corev1.Node, missing, lifted []string,
	repair bool) error {
	if len(missing) == 0 && len(lifted) == 0 {
		return nil
	}

	if err := r.patchNode(ctx, node, desired); err != nil {
		return fmt.Errorf("failed to quarantine node %s: %w", node.Name, err)
	}

	if len(lifted) > 0 {
		klog.FromContext(ctx).Info("Lifted the parts of the old plan", "node", node.Name, "parts", lifted)
	}

	switch {
	case len(missing) == 0:
	case !repair:
		klog.FromContext(ctx).V(2).Info("Quarantined node", "node", node.Name, "parts", missing)
	default:
		countRepairs(missing)
		klog.FromContext(ctx).Info("Applied the quarantine again: the node lacked a part of it", "node", node.Name,
			"parts", missing)
	}

	return nil
}

// checkNodeVersion sends a patch with only the resourceVersion of the cached node: a stale cache gets a conflict.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.GetNode
func (r *Reconciler) checkNodeVersion(ctx context.Context, cached *corev1.Node) error {
	patch, err := json.Marshal(map[string]map[string]string{"metadata": {"resourceVersion": cached.ResourceVersion}})
	if err != nil {
		return err
	}

	_, err = r.nodes.Patch(ctx, cached.Name, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: Name})

	return err
}

// patchNode patches the difference of desired from the cached node to the Node, in one merge patch with its version.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.Patch
func (r *Reconciler) patchNode(ctx context.Context, cached, desired *corev1.Node) error {
	patch, err := kubeclient.VersionedNodeMergePatch(cached, desired)
	if err != nil || patch == nil {
		return err
	}

	if _, err := r.nodes.Patch(ctx, cached.Name, types.MergePatchType, patch,
		metav1.PatchOptions{FieldManager: Name}); err != nil {
		return fmt.Errorf("failed to patch node %s: %w", cached.Name, err)
	}

	countNodeChanges(cached, desired)

	return nil
}
