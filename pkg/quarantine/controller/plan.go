package controller

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// plan recommends the QuarantinePlan of failures from their rules and the Node: Quarantine for an open failure.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.planPass
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.evaluateSessionActions
func (r *Reconciler) plan(ctx context.Context, name string,
	failures []*v1alpha1.IncidentEntry) (plan *v1alpha1.QuarantinePlan, enabled bool, err error) {
	if len(failures) == 0 {
		klog.FromContext(ctx).V(2).Info("No failure gives a rule for the quarantine", "node", name)

		return nil, false, nil
	}

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	plan = &v1alpha1.QuarantinePlan{Operation: v1alpha1.QuarantineOperationUnquarantine}
	if failures[0].Status == metav1.ConditionTrue {
		plan.Operation = v1alpha1.QuarantineOperationQuarantine
	}

	for _, failure := range failures {
		rule, err := pipelinepolicy.Decide(r.policies, pipelinepolicy.Quarantine, []*v1alpha1.IncidentEntry{failure},
			node)
		if err != nil {
			return nil, false, fmt.Errorf("failed to plan the quarantine of node %s: %w", name, err)
		}

		if rule.Section != nil && rule.Section.Enabled {
			enabled = true

			withSection(plan, rule.Section)
		}
	}

	if !enabled {
		klog.FromContext(ctx).V(2).Info("No rule turns the quarantine on", "node", name, "failure", failures[0].Type)

		return nil, false, nil
	}

	klog.FromContext(ctx).V(2).Info("Planned the quarantine", "node", name, "failure", failures[0].Type, "operation",
		plan.Operation, "cordon", plan.Cordon != nil, "taints", plan.Taints, "labels", plan.Labels)

	return plan, true, nil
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
