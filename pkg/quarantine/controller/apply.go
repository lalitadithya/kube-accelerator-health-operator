package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// apply moves from the stored plan to newPlan of planPolicy on the cached Node; true: a lower type holds the old plan.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.runSteps2And3
func (r *Reconciler) apply(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	newPlan *incidentv1alpha1.QuarantinePlan,
	planPolicy string,
) (metav1.Condition, bool, error) {
	oldPlan, _ := storedPlan(incident)

	if err := r.checkLabelKeys(oldPlan, newPlan); err != nil {
		return metav1.Condition{}, false, fmt.Errorf("failed to check the label keys: %w", err)
	}

	name := incidentv1alpha1.NodeName(&incident.Spec)

	node := &corev1.Node{}
	if err := r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return metav1.Condition{}, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	holdCondition, held, err := r.holdForDeescalation(ctx, incident, node, oldPlan, newPlan)
	if err != nil {
		return metav1.Condition{}, true, fmt.Errorf("failed to hold node %s: %w", name, err)
	}

	if held {
		return holdCondition, true, nil
	}

	if newPlan.Operation == incidentv1alpha1.QuarantineOperationUnquarantine {
		condition, err := r.release(ctx, incident, node, newPlan)
		if err != nil {
			return metav1.Condition{}, false, fmt.Errorf("failed to release node %s: %w", name, err)
		}

		return condition, false, nil
	}

	condition, err := r.quarantine(ctx, incident, node, newPlan, planPolicy)
	if err != nil {
		return metav1.Condition{}, false, fmt.Errorf("failed to quarantine node %s: %w", name, err)
	}

	return condition, false, nil
}

// checkLabelKeys returns an error for a label of the plans whose key the Node cache does not keep.
func (r *Reconciler) checkLabelKeys(plans ...*incidentv1alpha1.QuarantinePlan) error {
	for _, plan := range plans {
		if plan == nil {
			continue
		}

		for _, label := range plan.Labels {
			if !r.nodeKeys.KeepsLabel(label.Key) {
				return fmt.Errorf("the cache keeps no Node label %s of the quarantine plan", label.Key)
			}
		}
	}

	return nil
}

// holdForRemediation returns the condition of a quarantined node while Remediated is InProgress or terminal, and true.
func holdForRemediation(incident *incidentv1alpha1.Incident) (metav1.Condition, bool, error) {
	if !meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType) {
		return metav1.Condition{}, false, nil
	}

	remediatedReason := incidentv1alpha1.ConditionReason(incident.Status.Conditions, incidentv1alpha1.ConditionRemediated)

	switch remediatedReason {
	case incidentv1alpha1.ReasonInProgress:
		return quarantinedCondition(incident, reasonSucceeded, "Waiting for remediation"), true, nil
	case incidentv1alpha1.ReasonFailed:
		return quarantinedCondition(incident, reasonSucceeded, "Holding the node: the remediation failed"), true, nil
	case "", incidentv1alpha1.ReasonSucceeded:
		return metav1.Condition{}, false, nil
	default:
		return metav1.Condition{}, false, fmt.Errorf(
			"the condition Remediated of node %s has the unknown reason %s",
			incidentv1alpha1.NodeName(&incident.Spec),
			remediatedReason,
		)
	}
}

// holdForDeescalation keeps oldPlan at a lower newPlan while the remediation holds the node, and repairs oldPlan.
func (r *Reconciler) holdForDeescalation(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	node *corev1.Node,
	oldPlan *incidentv1alpha1.QuarantinePlan,
	newPlan *incidentv1alpha1.QuarantinePlan,
) (metav1.Condition, bool, error) {
	deescalation := oldPlan != nil && stage.TypeRank(newPlan.Type) < stage.TypeRank(oldPlan.Type)
	if !deescalation {
		return metav1.Condition{}, false, nil
	}

	condition, hold, err := holdForRemediation(incident)
	if err != nil {
		return metav1.Condition{}, true, fmt.Errorf("failed to check the remediation: %w", err)
	}

	if !hold {
		return metav1.Condition{}, false, nil
	}

	desired := node.DeepCopy()
	missing := nodequarantine.Apply(ctx, desired, oldPlan)

	if err := r.addMissing(ctx, node, desired, missing, nodequarantine.Parts{}, true); err != nil {
		return metav1.Condition{}, true, fmt.Errorf("failed to add the missing parts of the held plan: %w", err)
	}

	return condition, true, nil
}

// quarantine admits a first quarantine in policy, adds the parts of newPlan that the node lacks, and lifts old parts.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.startOnNode
func (r *Reconciler) quarantine(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	node *corev1.Node,
	newPlan *incidentv1alpha1.QuarantinePlan,
	policy string,
) (metav1.Condition, error) {
	oldPlan, _ := storedPlan(incident)
	quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)
	desired := node.DeepCopy()

	lifted := nodequarantine.Lift(desired, onlyIn(oldPlan, newPlan))
	missing := nodequarantine.Apply(ctx, desired, newPlan)

	if !quarantined {
		admitted, err := breaker.Admit(ctx, policy, node)
		if err != nil {
			return metav1.Condition{}, fmt.Errorf("failed to admit the quarantine in the circuit breakers: %w", err)
		}

		if !admitted {
			return quarantinedCondition(incident, reasonRunning, breaker.WaitMessage), nil
		}
	}

	repair := quarantined && apiequality.Semantic.DeepEqual(oldPlan, newPlan)
	if err := r.addMissing(ctx, node, desired, missing, lifted, repair); err != nil {
		return metav1.Condition{}, fmt.Errorf("failed to add the missing parts: %w", err)
	}

	return quarantinedCondition(incident, reasonSucceeded, "Quarantined"), nil
}

// onlyIn returns the parts of the Quarantine plan oldPlan that newPlan lacks, or an empty plan for no such plan.
func onlyIn(oldPlan, newPlan *incidentv1alpha1.QuarantinePlan) *incidentv1alpha1.QuarantinePlan {
	storedQuarantine := oldPlan != nil && oldPlan.Operation == incidentv1alpha1.QuarantineOperationQuarantine
	if !storedQuarantine {
		return &incidentv1alpha1.QuarantinePlan{}
	}

	parts := &incidentv1alpha1.QuarantinePlan{Operation: oldPlan.Operation}
	if oldPlan.Cordon != nil && newPlan.Cordon == nil {
		parts.Cordon = &incidentv1alpha1.Cordon{}
	}

	for _, taint := range oldPlan.Taints {
		if !slices.Contains(newPlan.Taints, taint) {
			parts.Taints = append(parts.Taints, taint)
		}
	}

	for _, label := range oldPlan.Labels {
		keyInNewPlan := slices.ContainsFunc(newPlan.Labels, func(newLabel incidentv1alpha1.QuarantineLabel) bool {
			return newLabel.Key == label.Key
		})
		if !keyInNewPlan {
			parts.Labels = append(parts.Labels, label)
		}
	}

	return parts
}

// release lifts the parts of newPlan and of a Quarantine stored plan from the node, on each pass until the delete.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.releaseClearedFaults
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.performUncordon
func (r *Reconciler) release(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	node *corev1.Node,
	newPlan *incidentv1alpha1.QuarantinePlan,
) (metav1.Condition, error) {
	oldPlan, _ := storedPlan(incident)
	unquarantined := quarantinedCondition(incident, reasonUnquarantined, "Unquarantined")
	desired := node.DeepCopy()

	var storedQuarantine *incidentv1alpha1.QuarantinePlan

	isQuarantinePlan := oldPlan != nil && oldPlan.Operation == incidentv1alpha1.QuarantineOperationQuarantine
	if isQuarantinePlan {
		storedQuarantine = oldPlan
	}

	lifted := nodequarantine.Lift(desired, newPlan, storedQuarantine)

	if lifted.Empty() {
		if err := r.checkNodeVersion(ctx, node); err != nil {
			return metav1.Condition{}, fmt.Errorf("failed to check the version of the Node: %w", err)
		}
	} else {
		if err := r.patchNode(ctx, node, desired); err != nil {
			return metav1.Condition{}, fmt.Errorf("failed to lift the parts: %w", err)
		}

		countParts(directionRemoved, lifted)
		klog.FromContext(ctx).Info("Released node", "node", node.Name, "parts", lifted)
	}

	quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)
	if quarantined {
		if err := breaker.Release(ctx, storedPolicy(incident), node.Name); err != nil {
			return metav1.Condition{}, fmt.Errorf("failed to release the quarantine in the circuit breakers: %w", err)
		}
	}

	return unquarantined, nil
}

// addMissing patches desired to node when it adds or lifts parts, and logs new parts, or counts a repair of the plan.
func (r *Reconciler) addMissing(
	ctx context.Context,
	node *corev1.Node,
	desired *corev1.Node,
	missing nodequarantine.Parts,
	lifted nodequarantine.Parts,
	repair bool,
) error {
	logger := klog.FromContext(ctx)

	if missing.Empty() && lifted.Empty() {
		return nil
	}

	if err := r.patchNode(ctx, node, desired); err != nil {
		return fmt.Errorf("failed to update the Node: %w", err)
	}

	countParts(directionApplied, missing)
	countParts(directionRemoved, lifted)

	if !lifted.Empty() {
		logger.Info("Lifted the parts of the old plan", "node", node.Name, "parts", lifted)
	}

	switch {
	case missing.Empty():
	case !repair:
		logger.V(2).Info("Quarantined node", "node", node.Name, "parts", missing)
	default:
		repairs.Inc()
		logger.Info("Applied the quarantine again: the node lacked a part of it", "node", node.Name, "parts", missing)
	}

	return nil
}

// checkNodeVersion sends a patch with only the resourceVersion of the cached node: a stale cache gets a conflict.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.GetNode
func (r *Reconciler) checkNodeVersion(ctx context.Context, cached *corev1.Node) error {
	patch, err := json.Marshal(map[string]map[string]string{"metadata": {"resourceVersion": cached.ResourceVersion}})
	if err != nil {
		return fmt.Errorf("failed to encode the patch: %w", err)
	}

	_, err = r.nodes.Patch(ctx, cached.Name, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: Name})
	if err != nil {
		return fmt.Errorf("failed to patch the resourceVersion of node %s: %w", cached.Name, err)
	}

	return nil
}

// patchNode patches the difference of desired from the cached node to the Node, in one merge patch with its version.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.Patch
func (r *Reconciler) patchNode(ctx context.Context, cached, desired *corev1.Node) error {
	patch, err := kubeclient.VersionedNodeMergePatch(cached, desired)
	if err != nil {
		return fmt.Errorf("failed to build the patch of node %s: %w", cached.Name, err)
	}

	if patch == nil {
		return nil
	}

	_, err = r.nodes.Patch(ctx, cached.Name, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: Name})
	if err != nil {
		return fmt.Errorf("failed to patch node %s: %w", cached.Name, err)
	}

	return nil
}
