package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// plan makes the LogCollectionPlan of the selected entry of spec and its rule: nil with no rule on.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: FaultRemediationReconciler.runLogCollector
func (r *Reconciler) plan(
	ctx context.Context,
	spec *incidentv1alpha1.IncidentSpec,
) (*incidentv1alpha1.LogCollectionPlan, string, error) {
	logger := klog.FromContext(ctx)

	entry := stage.SelectedEntry(spec)
	if entry == nil {
		return nil, "", nil
	}

	name := spec.NodeMeta.Name

	node := &corev1.Node{}
	if err := r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, "", fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	rule, err := pipelinepolicy.Decide(ctx, r.policies, pipelinepolicy.LogCollection, entry, node)
	if err != nil {
		return nil, "", fmt.Errorf("failed to evaluate the log collection rules: %w", err)
	}

	if rule.Policy == nil || !rule.Policy.Enabled {
		logger.V(2).Info("No rule turns the log collection on", "node", name, "entryType", entry.Type)

		return nil, "", nil
	}

	plan := &incidentv1alpha1.LogCollectionPlan{
		Type:     entry.Type,
		Revision: stage.EntryRevision(entry),
	}

	logger.V(2).Info("Planned the log collection",
		"node", name,
		"entryType", entry.Type,
		"revision", plan.Revision,
		"rule", rule.Name)

	return plan, rule.Name, nil
}
