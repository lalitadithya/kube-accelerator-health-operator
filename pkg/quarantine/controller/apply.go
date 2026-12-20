package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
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

// apply diffs newPlan against the cached Node, and patches the difference; oldPlan is for a later undo of its parts.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.runSteps2And3
func (r *Reconciler) apply(ctx context.Context, incident *v1alpha1.Incident,
	_, newPlan *v1alpha1.QuarantinePlan) (metav1.Condition, error) {
	node := &corev1.Node{}
	if err := r.client.Get(ctx, client.ObjectKey{Name: incident.Name}, node); err != nil {
		return metav1.Condition{}, fmt.Errorf("failed to read node %s from the cache: %w", incident.Name, err)
	}

	if newPlan.Operation == v1alpha1.QuarantineOperationUnquarantine {
		return r.release(ctx, incident, node, newPlan)
	}

	return r.quarantine(ctx, incident, node, newPlan)
}

// quarantine adds the parts of plan that the node lacks, after a check of the breakers for a new quarantine that does.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.startOnNode
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.recordCordonEventInCircuitBreaker
func (r *Reconciler) quarantine(ctx context.Context, incident *v1alpha1.Incident, node *corev1.Node,
	plan *v1alpha1.QuarantinePlan) (metav1.Condition, error) {
	quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)
	desired := node.DeepCopy()

	missing := nodequarantine.Apply(ctx, desired, plan)
	if !quarantined && len(missing) > 0 {
		stop, err := r.breakerStops(ctx)
		if err != nil {
			return metav1.Condition{}, err
		}

		if stop {
			return quarantinedCondition(incident, reasonRunning, "Waiting for a circuit breaker"), nil
		}
	}

	if err := r.addMissing(ctx, node, desired, missing, quarantined); err != nil {
		return metav1.Condition{}, err
	}

	if !quarantined {
		for _, cb := range r.breakers {
			cb.AddCordonEvent(node.Name)
		}
	}

	return quarantinedCondition(incident, reasonSucceeded, "Quarantined"), nil
}

// release changes nothing on the node while it waits for the revalidation, and else lifts the parts of plan once.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.releaseClearedFaults
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.performUncordon
func (r *Reconciler) release(ctx context.Context, incident *v1alpha1.Incident, node *corev1.Node,
	plan *v1alpha1.QuarantinePlan) (metav1.Condition, error) {
	if waitsForRevalidation(incident) {
		return quarantinedCondition(incident, reasonSucceeded, "Waiting for revalidation"), nil
	}

	unquarantined := quarantinedCondition(incident, reasonUnquarantined, "Unquarantined")
	if stage.Reports(incident, conditionType, reasonUnquarantined) {
		return unquarantined, nil
	}

	desired := node.DeepCopy()

	lifted := nodequarantine.Lift(desired, plan)
	if len(lifted) == 0 {
		return unquarantined, nil
	}

	if err := r.patchNode(ctx, node, desired); err != nil {
		return metav1.Condition{}, fmt.Errorf("failed to release node %s: %w", node.Name, err)
	}

	klog.FromContext(ctx).Info("Unquarantined node", "node", node.Name, "parts", lifted)

	return unquarantined, nil
}

// waitsForRevalidation reports whether a quarantined node with Revalidated or Remediated lacks Revalidated Succeeded.
func waitsForRevalidation(incident *v1alpha1.Incident) bool {
	conditions := incident.Status.Conditions

	return meta.IsStatusConditionTrue(conditions, conditionType) &&
		(meta.FindStatusCondition(conditions, v1alpha1.ConditionRevalidated) != nil ||
			meta.FindStatusCondition(conditions, v1alpha1.ConditionRemediated) != nil) &&
		!stage.Reports(incident, v1alpha1.ConditionRevalidated, v1alpha1.ReasonSucceeded)
}

// addMissing patches to node the parts of desired that node lacks, and logs a new quarantine, or counts a repair.
// NVSentinel: fault-quarantine/pkg/informer/node_informer.go: NodeInformer.DetectManualChange
func (r *Reconciler) addMissing(ctx context.Context, node, desired *corev1.Node, missing []string,
	quarantined bool) error {
	if len(missing) == 0 {
		return nil
	}

	if err := r.patchNode(ctx, node, desired); err != nil {
		return fmt.Errorf("failed to quarantine node %s: %w", node.Name, err)
	}

	if !quarantined {
		klog.FromContext(ctx).V(2).Info("Quarantined node", "node", node.Name, "parts", missing)

		return nil
	}

	countRepairs(missing)
	klog.FromContext(ctx).Info("Applied the quarantine again: the node lacked a part of it", "node", node.Name,
		"parts", missing)

	return nil
}

// patchNode patches the difference of desired from the cached node to the Node, in one merge patch.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.Patch
func (r *Reconciler) patchNode(ctx context.Context, cached, desired *corev1.Node) error {
	patch, err := kubeclient.NodeMergePatch(cached, desired)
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
