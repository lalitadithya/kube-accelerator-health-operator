package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// plan makes the DrainPlan of the selected entry of spec and the policy of its rule: nil with none, off with no rule.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.decideFault
// NVSentinel: commons/pkg/drain/drain.go: PartialDrainEntity
func (r *Reconciler) plan(
	ctx context.Context,
	spec *incidentv1alpha1.IncidentSpec,
) (plan *incidentv1alpha1.DrainPlan, policy string, enabled bool, err error) {
	logger := klog.FromContext(ctx)

	entry := stage.SelectedEntry(spec)
	if entry == nil {
		return nil, "", true, nil
	}

	name := incidentv1alpha1.NodeName(spec)

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, "", false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	section, policy, err := r.evaluator.PlanSection(ctx, entry, node)
	if err != nil {
		return nil, "", false, fmt.Errorf("failed to find the drain section of the entry: %w", err)
	}

	if section == nil {
		return nil, "", false, nil
	}

	plan = &incidentv1alpha1.DrainPlan{
		Type:       entry.Type,
		Devices:    stage.DrainScope(entry),
		Policies:   section.DeepCopy().Policies,
		Occurrence: stage.EntryOccurrence(entry),
	}

	logger.V(2).Info("Planned the drain",
		"node", name,
		"entryType", entry.Type,
		"devices", plan.Devices,
		"occurrence", plan.Occurrence,
		"policy", policy)

	return plan, policy, true, nil
}
