package controller

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	quarantinenode "github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/node"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// plan recommends a QuarantinePlan and its rule: Quarantine, or with no unresolved entry Unquarantine.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.planPass
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.evaluateSessionActions
func (r *Reconciler) plan(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
) (plan *incidentv1alpha1.QuarantinePlan, rule string, enabled bool, err error) {
	logger := klog.FromContext(ctx)
	spec := &incident.Spec
	name := spec.NodeMeta.Name

	selected := stage.SelectedEntry(spec)
	if selected == nil {
		stageActed := meta.FindStatusCondition(incident.Status.Conditions, conditionType) != nil
		if !stageActed {
			logger.V(2).Info("Skipped the reconcile: no entry has an unresolved impact, and the Incident has no "+
				"condition Quarantined",
				"node", name)

			return nil, rule, false, nil
		}

		return unquarantinePlan(incident), storedRule(incident), true, nil
	}

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, rule, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	decision, err := pipelinepolicy.Decide(ctx, r.policies, pipelinepolicy.Quarantine, selected, node)
	if err != nil {
		return nil, rule, false, fmt.Errorf("failed to find the rule of the entry %s: %w", selected.Type, err)
	}

	rule = decision.Name

	policy := decision.Policy
	if policy == nil || !policy.Enabled {
		logger.V(2).Info("No rule turns the quarantine on", "node", name, "entryType", selected.Type)

		return nil, rule, false, nil
	}

	plan = &incidentv1alpha1.QuarantinePlan{
		Operation: incidentv1alpha1.QuarantineOperationQuarantine,
		Type:      selected.Type,
		Cordon:    policy.Cordon.DeepCopy(),
	}

	if taint := policy.Taint; taint != nil {
		plan.Taints = []incidentv1alpha1.QuarantineTaint{{Key: taint.Key, Value: taint.Value, Effect: taint.Effect}}
	}

	if label := policy.Label; label != nil {
		plan.Labels = []incidentv1alpha1.QuarantineLabel{*label}
	}

	logger.V(2).Info("Planned the quarantine",
		"node", name,
		"entryType", plan.Type,
		"rule", rule,
		"cordon", quarantinenode.Cordons(plan),
		"taints", plan.Taints,
		"labels", plan.Labels)

	return plan, rule, true, nil
}

// unquarantinePlan returns the Unquarantine plan of incident: the cordon, the taints and the labels of its stored plan.
func unquarantinePlan(incident *incidentv1alpha1.Incident) *incidentv1alpha1.QuarantinePlan {
	unquarantine := &incidentv1alpha1.QuarantinePlan{Operation: incidentv1alpha1.QuarantineOperationUnquarantine}

	if stored := storedPlan(incident); stored != nil {
		unquarantine.Cordon = stored.Cordon.DeepCopy()
		unquarantine.Taints = slices.Clone(stored.Taints)
		unquarantine.Labels = slices.Clone(stored.Labels)
	}

	return unquarantine
}
