package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// plan makes the DrainPlan of the open failure of failures from its rule and the Node: nil with none, off with no rule.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.decideFault
// NVSentinel: commons/pkg/drain/drain.go: PartialDrainEntity
func (r *Reconciler) plan(ctx context.Context, name string,
	failures []*v1alpha1.IncidentEntry) (plan *v1alpha1.DrainPlan, enabled bool, err error) {
	if len(failures) == 0 || failures[0].Status != metav1.ConditionTrue {
		return nil, true, nil
	}

	failure := failures[0]

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	section, err := r.evaluator.PlanSection(ctx, failure, node)
	if err != nil {
		return nil, false, fmt.Errorf("failed to plan the drain of node %s: %w", name, err)
	}

	if section == nil {
		return nil, false, nil
	}

	devices, _, err := stage.DrainScope([]v1alpha1.IncidentEntry{*failure})
	if err != nil {
		return nil, false, fmt.Errorf("failed to plan the drain of node %s: %w", name, err)
	}

	plan = &v1alpha1.DrainPlan{Devices: devices, Policies: section.DeepCopy().Policies}

	klog.FromContext(ctx).V(2).Info("Planned the drain", "node", name, "failure", failure.Type, "devices",
		plan.Devices)

	return plan, true, nil
}
