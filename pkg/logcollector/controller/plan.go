package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// plan makes the LogCollectionPlan of the selected entry of spec from its rule and the Node: nil with no rule on.
// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: FaultRemediationReconciler.runLogCollector
func (r *Reconciler) plan(ctx context.Context, spec *v1alpha1.IncidentSpec) (*v1alpha1.LogCollectionPlan, error) {
	failure := stage.SelectedEntry(spec)
	if failure == nil {
		return nil, nil
	}

	name := v1alpha1.NodeName(spec)

	node := &corev1.Node{}
	if err := r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	rule, err := pipelinepolicy.Decide(ctx, r.policies, pipelinepolicy.LogCollection, failure, node)
	if err != nil {
		return nil, fmt.Errorf("failed to evaluate the log collection rules: %w", err)
	}

	if rule.Section == nil || !rule.Section.Enabled {
		klog.FromContext(ctx).V(2).Info("No rule turns the log collection on", "node", name, "failure", failure.Type)

		return nil, nil
	}

	klog.FromContext(ctx).V(2).Info("Planned the log collection", "node", name, "failure", failure.Type, "rule",
		rule.Name)

	return &v1alpha1.LogCollectionPlan{Type: failure.Type}, nil
}
