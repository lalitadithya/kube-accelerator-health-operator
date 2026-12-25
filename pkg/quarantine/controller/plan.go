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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// plan recommends the QuarantinePlan of incident and the rule that decides it: Quarantine, else Unquarantine, no rule.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.planPass
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.evaluateSessionActions
func (r *Reconciler) plan(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
) (plan *incidentv1alpha1.QuarantinePlan, rule quarantineRule, enabled bool, err error) {
	logger := klog.FromContext(ctx)
	spec := &incident.Spec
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

		return nil, rule, false, nil
	}

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, rule, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	rule, enabled, err = r.addSections(ctx, plan, entries, node)
	if err != nil {
		return nil, rule, false, err
	}

	quarantineHolds := meta.IsStatusConditionTrue(incident.Status.Conditions, conditionType)
	if !enabled && quarantineHolds {
		logger.Info("Kept the quarantine: no rule with an enabled quarantine matches the entries of the node",
			"node", name,
			"operation", plan.Operation)

		return nil, rule, false, nil
	}

	if !enabled {
		logger.V(2).Info("No rule turns the quarantine on", "node", name, "operation", plan.Operation)

		return nil, rule, false, nil
	}

	logger.V(2).Info("Planned the quarantine",
		"node", name,
		"entryType", plan.Type,
		"operation", plan.Operation,
		"rule", rule.name,
		"cordon", plan.Cordon != nil,
		"taints", plan.Taints,
		"labels", plan.Labels)

	return plan, rule, true, nil
}

// addSections adds to plan the enabled sections of the rules of entries, and returns the rule of a Quarantine plan.
func (r *Reconciler) addSections(
	ctx context.Context,
	plan *incidentv1alpha1.QuarantinePlan,
	entries []*incidentv1alpha1.IncidentEntry,
	node *corev1.Node,
) (rule quarantineRule, enabled bool, err error) {
	for _, entry := range entries {
		decision, err := pipelinepolicy.Decide(ctx, r.policies, pipelinepolicy.Quarantine, entry, node)
		if err != nil {
			return quarantineRule{}, false, fmt.Errorf("failed to find the rule of the entry %s: %w", entry.Type, err)
		}

		if decision.Section != nil && decision.Section.Enabled {
			enabled = true

			withSection(plan, decision.Section)
		}

		if plan.Operation == incidentv1alpha1.QuarantineOperationQuarantine {
			rule = quarantineRule{policy: decision.Policy, name: decision.Name}
		}
	}

	return rule, enabled, nil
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
