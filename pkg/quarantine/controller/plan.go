package controller

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// plan recommends the QuarantinePlan of spec: Quarantine for the selected entry, else Unquarantine for the failures.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.planPass
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.evaluateSessionActions
func (r *Reconciler) plan(ctx context.Context,
	spec *v1alpha1.IncidentSpec) (plan *v1alpha1.QuarantinePlan, enabled bool, err error) {
	name := v1alpha1.NodeName(spec)
	plan = &v1alpha1.QuarantinePlan{Operation: v1alpha1.QuarantineOperationUnquarantine}

	selected := stage.SelectedEntry(spec)
	if selected != nil {
		plan.Operation, plan.Type = v1alpha1.QuarantineOperationQuarantine, selected.Type
	}

	failures := planFailures(spec, selected)
	if len(failures) == 0 {
		klog.FromContext(ctx).V(2).Info("No failure gives a rule for the quarantine", "node", name)

		return nil, false, nil
	}

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	for _, failure := range failures {
		rule, err := pipelinepolicy.Decide(ctx, r.policies, pipelinepolicy.Quarantine, failure, node)
		if err != nil {
			return nil, false, fmt.Errorf("failed to find the rule of the failure %s: %w", failure.Type, err)
		}

		if rule.Section != nil && rule.Section.Enabled {
			enabled = true

			withSection(plan, rule.Section)
		}
	}

	if !enabled {
		klog.FromContext(ctx).V(2).Info("No rule turns the quarantine on", "node", name, "operation", plan.Operation)

		return nil, false, nil
	}

	klog.FromContext(ctx).V(2).Info("Planned the quarantine", "node", name, "type", plan.Type, "operation",
		plan.Operation, "cordon", plan.Cordon != nil, "taints", plan.Taints, "labels", plan.Labels)

	return plan, true, nil
}

// planFailures returns the failures whose rules give a plan: the selected entry, or with none each entry with impacts.
func planFailures(spec *v1alpha1.IncidentSpec, selected *v1alpha1.IncidentEntry) []*v1alpha1.IncidentEntry {
	if selected != nil {
		return []*v1alpha1.IncidentEntry{selected}
	}

	var failures []*v1alpha1.IncidentEntry

	for i := range spec.Incidents {
		if len(spec.Incidents[i].Impact) > 0 {
			failures = append(failures, &spec.Incidents[i])
		}
	}

	return failures
}

// withSection adds to plan the cordon, the taint and the label of section that plan does not have.
func withSection(plan *v1alpha1.QuarantinePlan, section *v1alpha1.QuarantineSection) {
	if section.Cordon != nil {
		plan.Cordon = &v1alpha1.Cordon{}
	}

	if taint := section.Taint; taint != nil {
		quarantineTaint := v1alpha1.QuarantineTaint{Key: taint.Key, Value: taint.Value, Effect: taint.Effect}
		if !slices.Contains(plan.Taints, quarantineTaint) {
			plan.Taints = append(plan.Taints, quarantineTaint)
		}
	}

	if label := section.Label; label != nil && !slices.Contains(plan.Labels, *label) {
		plan.Labels = append(plan.Labels, *label)
	}
}
