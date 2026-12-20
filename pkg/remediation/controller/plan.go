package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// plan makes the RemediationPlan of the open failure of failures from its rule: nil with none, off with no rule.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.decideCandidates
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.getTestsForHealthEvent
func (r *Reconciler) plan(ctx context.Context, name string,
	failures []*v1alpha1.IncidentEntry) (plan *v1alpha1.RemediationPlan, enabled bool, err error) {
	if len(failures) == 0 || failures[0].Status != metav1.ConditionTrue {
		return nil, true, nil
	}

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	rule, err := pipelinepolicy.Decide(r.policies, pipelinepolicy.Remediation, failures, node)
	if err != nil {
		return nil, false, fmt.Errorf("failed to plan the remediation of node %s: %w", name, err)
	}

	if rule.Section == nil || !rule.Section.Enabled {
		klog.FromContext(ctx).V(2).Info("No rule turns the remediation on", "node", name, "failure", failures[0].Type)

		return nil, false, nil
	}

	plan = &v1alpha1.RemediationPlan{Entities: plannedEntities(failures),
		Parameters: maps.Clone(rule.Section.Parameters), Tests: slices.Clone(r.tests[rule.Name])}

	klog.FromContext(ctx).V(2).Info("Planned the remediation", "node", name, "failure", failures[0].Type,
		"entities", len(plan.Entities), "parameters", plan.Parameters, "tests", plan.Tests)

	return plan, true, nil
}

// plannedEntities returns an entity for each impact of failures: the type of its failure and the place of its impact.
func plannedEntities(failures []*v1alpha1.IncidentEntry) []v1alpha1.PlannedEntity {
	var entities []v1alpha1.PlannedEntity

	for _, failure := range failures {
		var index int32

		for _, impact := range failure.Impact {
			entities = append(entities, v1alpha1.PlannedEntity{Type: failure.Type, Index: index,
				Selector: impact.Selector})
			index++
		}
	}

	return entities
}
