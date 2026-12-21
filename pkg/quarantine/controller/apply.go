package controller

import (
	"context"
	"encoding/json"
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
)

// apply diffs newPlan against the cached Node, and patches the difference; true: the stored plan holds the node.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.runSteps2And3
func (r *Reconciler) apply(ctx context.Context, incident *v1alpha1.Incident,
	_, newPlan *v1alpha1.QuarantinePlan) (metav1.Condition, bool, error) {
	node := &corev1.Node{}
	if err := r.client.Get(ctx, client.ObjectKey{Name: incident.Name}, node); err != nil {
		return metav1.Condition{}, false, fmt.Errorf("failed to read node %s from the cache: %w", incident.Name, err)
	}

	if newPlan.Operation == v1alpha1.QuarantineOperationUnquarantine {
		return r.release(ctx, incident, node, newPlan)
	}

	condition, err := r.quarantine(ctx, incident, node, newPlan)

	return condition, false, err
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

// release holds a quarantined node while Remediated is InProgress or Failed (true), and else lifts the parts of plan.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.releaseClearedFaults
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.performUncordon
func (r *Reconciler) release(ctx context.Context, incident *v1alpha1.Incident, node *corev1.Node,
	plan *v1alpha1.QuarantinePlan) (metav1.Condition, bool, error) {
	if meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType) {
		switch reason := v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated); reason {
		case v1alpha1.ReasonInProgress:
			return quarantinedCondition(incident, reasonSucceeded, "Waiting for remediation"), true, nil
		case v1alpha1.ReasonFailed:
			return quarantinedCondition(incident, reasonSucceeded, "Holding the node: the remediation failed"), true,
				nil
		case "", v1alpha1.ReasonSucceeded:
		default:
			return metav1.Condition{}, false, fmt.Errorf("the condition Remediated of node %s has the reason %s, "+
				"which the release does not know", node.Name, reason)
		}
	}

	unquarantined := quarantinedCondition(incident, reasonUnquarantined, "Unquarantined")
	if v1alpha1.ConditionReason(incident.Status.Conditions, conditionType) == reasonUnquarantined {
		return unquarantined, false, nil
	}

	desired := node.DeepCopy()

	lifted := nodequarantine.Lift(desired, plan)
	if len(lifted) == 0 {
		if err := r.checkNodeVersion(ctx, node); err != nil {
			return metav1.Condition{}, false, fmt.Errorf("failed to release node %s with no part to lift: %w",
				node.Name, err)
		}

		return unquarantined, false, nil
	}

	if err := r.patchNode(ctx, node, desired); err != nil {
		return metav1.Condition{}, false, fmt.Errorf("failed to release node %s: %w", node.Name, err)
	}

	klog.FromContext(ctx).Info("Unquarantined node", "node", node.Name, "parts", lifted)

	return unquarantined, false, nil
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
