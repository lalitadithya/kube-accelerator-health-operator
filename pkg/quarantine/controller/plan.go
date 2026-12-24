package controller

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// plan recommends the QuarantinePlan of spec and the policy of its rule: Quarantine, else Unquarantine with no policy.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.planPass
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.evaluateSessionActions
func (r *Reconciler) plan(
	ctx context.Context,
	spec *incidentv1alpha1.IncidentSpec,
) (plan *incidentv1alpha1.QuarantinePlan, policy string, enabled bool, err error) {
	logger := klog.FromContext(ctx)
	name := incidentv1alpha1.NodeName(spec)
	plan = &incidentv1alpha1.QuarantinePlan{Operation: incidentv1alpha1.QuarantineOperationUnquarantine}

	selected := stage.SelectedEntry(spec)
	if selected != nil {
		plan.Operation = incidentv1alpha1.QuarantineOperationQuarantine
		plan.Type = selected.Type
	}

	entries := planEntries(spec, selected)
	if len(entries) == 0 {
		logger.V(2).Info("No entry gives a rule for the quarantine", "node", name)

		return nil, "", false, nil
	}

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, "", false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	for _, entry := range entries {
		rule, err := pipelinepolicy.Decide(ctx, r.policies, pipelinepolicy.Quarantine, entry, node)
		if err != nil {
			return nil, "", false, fmt.Errorf("failed to find the rule of the entry %s: %w", entry.Type, err)
		}

		if rule.Section != nil && rule.Section.Enabled {
			enabled = true

			withSection(plan, rule.Section)
		}

		if selected != nil {
			policy = rule.Policy
		}
	}

	if !enabled {
		logger.V(2).Info("No rule turns the quarantine on", "node", name, "operation", plan.Operation)

		return nil, "", false, nil
	}

	logger.V(2).Info("Planned the quarantine",
		"node", name,
		"entryType", plan.Type,
		"operation", plan.Operation,
		"policy", policy,
		"cordon", plan.Cordon != nil,
		"taints", plan.Taints,
		"labels", plan.Labels)

	return plan, policy, true, nil
}

// planEntries returns the entries whose rules give a plan: the selected entry, or with none each entry with impacts.
func planEntries(
	spec *incidentv1alpha1.IncidentSpec,
	selected *incidentv1alpha1.IncidentEntry,
) []*incidentv1alpha1.IncidentEntry {
	if selected != nil {
		return []*incidentv1alpha1.IncidentEntry{selected}
	}

	var entries []*incidentv1alpha1.IncidentEntry

	for i := range spec.Incidents {
		if len(spec.Incidents[i].Impact) > 0 {
			entries = append(entries, &spec.Incidents[i])
		}
	}

	return entries
}

// withSection adds to plan the cordon, the taint and the label of section that plan does not have.
func withSection(plan *incidentv1alpha1.QuarantinePlan, section *incidentv1alpha1.QuarantineSection) {
	if section.Cordon != nil {
		plan.Cordon = &incidentv1alpha1.Cordon{}
	}

	if taint := section.Taint; taint != nil {
		quarantineTaint := incidentv1alpha1.QuarantineTaint{
			Key:    taint.Key,
			Value:  taint.Value,
			Effect: taint.Effect,
		}

		if !slices.Contains(plan.Taints, quarantineTaint) {
			plan.Taints = append(plan.Taints, quarantineTaint)
		}
	}

	if label := section.Label; label != nil && !slices.Contains(plan.Labels, *label) {
		plan.Labels = append(plan.Labels, *label)
	}
}
