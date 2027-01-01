package controller

import (
	"context"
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
	quarantinenode "github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/node"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// apply moves the cached Node from the stored plan to newPlan of planRule; previous: a hold; refused: no admission.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.runSteps2And3
func (r *Reconciler) apply(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	newPlan *incidentv1alpha1.QuarantinePlan,
	planRule string,
) (condition metav1.Condition, previous bool, refused bool, err error) {
	oldPlan := storedPlan(incident)

	if err := r.checkLabelKeys(oldPlan, newPlan); err != nil {
		return metav1.Condition{}, false, false, fmt.Errorf("failed to check the label keys: %w", err)
	}

	name := incident.Spec.NodeMeta.Name

	node := &corev1.Node{}
	if err := r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return metav1.Condition{}, false, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	holdCondition, held, err := r.holdForDeescalation(ctx, incident, node, oldPlan, newPlan)
	if err != nil {
		return metav1.Condition{}, true, false, fmt.Errorf("failed to hold node %s: %w", name, err)
	}

	if held {
		return holdCondition, true, false, nil
	}

	if newPlan.Operation == incidentv1alpha1.QuarantineOperationUnquarantine {
		condition, err := r.unquarantine(ctx, incident, node, newPlan)
		if err != nil {
			return metav1.Condition{}, false, false, fmt.Errorf("failed to unquarantine node %s: %w", name, err)
		}

		return condition, false, false, nil
	}

	condition, refused, err = r.quarantine(ctx, incident, node, newPlan, planRule)
	if err != nil {
		return metav1.Condition{}, false, false, fmt.Errorf("failed to quarantine node %s: %w", name, err)
	}

	return condition, false, refused, nil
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

// holdForRemediation returns the condition of a quarantined node while Remediated runs or failed, and true.
func holdForRemediation(incident *incidentv1alpha1.Incident) (metav1.Condition, bool, error) {
	if !meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType) {
		return metav1.Condition{}, false, nil
	}

	remediatedReason := incidentv1alpha1.ConditionReason(incident.Status.Conditions, incidentv1alpha1.ConditionRemediated)

	switch remediatedReason {
	case incidentv1alpha1.ReasonStarted, incidentv1alpha1.ReasonInProgress:
		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonSucceeded,
			"Waiting for remediation",
		), true, nil
	case incidentv1alpha1.ReasonFailed:
		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonSucceeded,
			"Holding the node: the remediation failed",
		), true, nil
	case "", incidentv1alpha1.ReasonSucceeded:
		return metav1.Condition{}, false, nil
	default:
		return metav1.Condition{}, false, fmt.Errorf(
			"the condition Remediated of node %s has the unknown reason %s",
			incident.Spec.NodeMeta.Name,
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
	missing := quarantinenode.Apply(ctx, desired, oldPlan)

	if err := r.addMissing(ctx, node, desired, missing, quarantinenode.Parts{}, true); err != nil {
		return metav1.Condition{}, true, fmt.Errorf("failed to add the missing parts of the held plan: %w", err)
	}

	return condition, true, nil
}

// quarantine admits a first quarantine in the breaker of rule, adds new parts, lifts old ones; true: the refusal.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.startOnNode
func (r *Reconciler) quarantine(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	node *corev1.Node,
	newPlan *incidentv1alpha1.QuarantinePlan,
	rule string,
) (metav1.Condition, bool, error) {
	oldPlan := storedPlan(incident)
	quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)
	desired := node.DeepCopy()

	lifted := quarantinenode.Lift(desired, onlyIn(oldPlan, newPlan))
	missing := quarantinenode.Apply(ctx, desired, newPlan)

	if !quarantined {
		admitted, err := breaker.Admit(ctx, rule, node.Name)
		if err != nil {
			return metav1.Condition{}, false, fmt.Errorf("failed to admit the quarantine in the breaker of the rule: %w", err)
		}

		if !admitted {
			klog.FromContext(ctx).V(2).Info("Skipped the reconcile: the circuit breaker of the rule refused the quarantine",
				"node", node.Name,
				"rule", rule)

			return metav1.Condition{}, true, nil
		}
	}

	repair := quarantined && apiequality.Semantic.DeepEqual(oldPlan, newPlan)
	if err := r.addMissing(ctx, node, desired, missing, lifted, repair); err != nil {
		return metav1.Condition{}, false, fmt.Errorf("failed to add the missing parts: %w", err)
	}

	return incidentv1alpha1.StageCondition(
		incident,
		conditionType,
		incidentv1alpha1.ReasonSucceeded,
		"Quarantined",
	), false, nil
}

// onlyIn returns the parts of the Quarantine plan oldPlan that newPlan lacks, or an empty plan for no such plan.
func onlyIn(oldPlan, newPlan *incidentv1alpha1.QuarantinePlan) *incidentv1alpha1.QuarantinePlan {
	storedQuarantine := oldPlan != nil && oldPlan.Operation == incidentv1alpha1.QuarantineOperationQuarantine
	if !storedQuarantine {
		return &incidentv1alpha1.QuarantinePlan{}
	}

	parts := &incidentv1alpha1.QuarantinePlan{Operation: oldPlan.Operation}

	cordonGoes := quarantinenode.Cordons(oldPlan) && !quarantinenode.Cordons(newPlan)
	if cordonGoes {
		parts.Cordon = &incidentv1alpha1.Cordon{Enabled: true}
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

// unquarantine lifts the parts of newPlan, the stored plan, from the node, on each reconcile until the delete.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.releaseClearedFaults
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.performUncordon
func (r *Reconciler) unquarantine(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	node *corev1.Node,
	newPlan *incidentv1alpha1.QuarantinePlan,
) (metav1.Condition, error) {
	unquarantined := incidentv1alpha1.StageCondition(
		incident,
		conditionType,
		incidentv1alpha1.ReasonUnquarantined,
		"Unquarantined",
	)
	desired := node.DeepCopy()

	lifted := quarantinenode.Lift(desired, newPlan)

	if !lifted.Empty() {
		if err := r.patchNode(ctx, node, desired); err != nil {
			return metav1.Condition{}, fmt.Errorf("failed to lift the parts: %w", err)
		}

		countParts(directionRemoved, lifted)
		klog.FromContext(ctx).Info("Unquarantined node", "node", node.Name, "parts", lifted)
	}

	quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)
	if quarantined {
		if err := breaker.Unquarantine(ctx, storedRule(incident), node.Name); err != nil {
			return metav1.Condition{}, fmt.Errorf("failed to unquarantine the node in the breaker of the rule: %w", err)
		}
	}

	return unquarantined, nil
}

// addMissing patches desired to node when it adds or lifts parts, and logs new parts, or counts a repair of the plan.
func (r *Reconciler) addMissing(
	ctx context.Context,
	node *corev1.Node,
	desired *corev1.Node,
	missing quarantinenode.Parts,
	lifted quarantinenode.Parts,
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

// patchNode patches the difference of desired from the cached node to the Node, in one merge patch with its version.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.Patch
func (r *Reconciler) patchNode(ctx context.Context, cached, desired *corev1.Node) error {
	patch, err := kubeclient.VersionedNodeMergePatch(cached, desired)
	if err != nil {
		return fmt.Errorf("failed to build the patch of node %s: %w", cached.Name, err)
	}

	_, err = r.nodes.Patch(
		ctx,
		cached.Name,
		types.MergePatchType,
		patch,
		metav1.PatchOptions{FieldManager: sharedtypes.QuarantineController},
	)
	if err != nil {
		return fmt.Errorf("failed to patch node %s: %w", cached.Name, err)
	}

	return nil
}
