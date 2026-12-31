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

// plan makes the DrainPlan of the selected entry of spec and its rule: off with no unresolved entry or no rule.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.decideFault
// NVSentinel: commons/pkg/drain/drain.go: PartialDrainEntity
func (r *Reconciler) plan(
	ctx context.Context,
	spec *incidentv1alpha1.IncidentSpec,
) (plan *incidentv1alpha1.DrainPlan, ruleName string, enabled bool, err error) {
	logger := klog.FromContext(ctx)
	name := spec.NodeMeta.Name

	entry := stage.SelectedEntry(spec)
	if entry == nil {
		logger.V(2).Info("Skipped the reconcile: no entry has an unresolved impact", "node", name)

		return nil, "", false, nil
	}

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, "", false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	policy, ruleName, err := r.evaluator.PlanPolicy(ctx, entry, node)
	if err != nil {
		return nil, "", false, fmt.Errorf("failed to find the drain policy of the entry: %w", err)
	}

	if policy == nil {
		return nil, "", false, nil
	}

	plan = &incidentv1alpha1.DrainPlan{
		Type:        entry.Type,
		Devices:     stage.DrainScope(entry),
		PodPolicies: policy.DeepCopy().PodPolicies,
		Revision:    stage.EntryRevision(entry),
	}

	logger.V(2).Info("Planned the drain",
		"node", name,
		"entryType", entry.Type,
		"devices", plan.Devices,
		"revision", plan.Revision,
		"rule", ruleName)

	return plan, ruleName, true, nil
}
