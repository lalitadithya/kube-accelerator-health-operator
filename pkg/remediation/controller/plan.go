package controller

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// plan returns the plan of apply: nil with no new work, the stored plan at its generation, else a plan from the rule.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.decideCandidates
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.getTestsForHealthEvent
func (r *Reconciler) plan(ctx context.Context, spec *v1alpha1.IncidentSpec, oldPlan *v1alpha1.RemediationPlan,
	generationChanged, newWork bool) (plan *v1alpha1.RemediationPlan, enabled bool, err error) {
	switch {
	case !newWork:
		return nil, true, nil
	case !generationChanged:
		return oldPlan, true, nil
	}

	failure := stage.SelectedEntry(spec)
	if failure == nil {
		return nil, true, nil
	}

	name := v1alpha1.NodeName(spec)

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	rule, err := pipelinepolicy.Decide(ctx, r.policies, pipelinepolicy.Remediation, failure, node)
	if err != nil {
		return nil, false, fmt.Errorf("failed to evaluate the remediation rules: %w", err)
	}

	if rule.Section == nil || !rule.Section.Enabled {
		klog.FromContext(ctx).V(2).Info("No rule turns the remediation on", "node", name, "failure", failure.Type)

		return nil, false, nil
	}

	plan = &v1alpha1.RemediationPlan{Type: failure.Type, Targets: r.plannedTargets(failure),
		Parameters: maps.Clone(rule.Section.Parameters), Tests: slices.Clone(r.tests[rule.Name])}

	klog.FromContext(ctx).V(2).Info("Planned the remediation", "node", name, "failure", failure.Type,
		"targets", len(plan.Targets), "parameters", plan.Parameters, "tests", plan.Tests)

	return plan, true, nil
}

// plannedTargets returns a target for each entity of failure, resolved or not, in the order of their first impacts.
func (r *Reconciler) plannedTargets(failure *v1alpha1.IncidentEntry) []v1alpha1.RemediationTarget {
	var targets []v1alpha1.RemediationTarget

	for j := range failure.Impact {
		impact := &failure.Impact[j]

		entity, ok := v1alpha1.ImpactEntity(failure, impact)
		if !ok {
			continue
		}

		i := slices.IndexFunc(targets, func(t v1alpha1.RemediationTarget) bool { return t.Entity == entity })
		if i < 0 {
			targets = append(targets, v1alpha1.RemediationTarget{Entity: entity, Ladder: r.mergedLadder(failure, entity)})
			i = len(targets) - 1
		}

		for _, test := range impact.ValidationTests {
			if !slices.Contains(targets[i].Tests, test) {
				targets[i].Tests = append(targets[i].Tests, test)
			}
		}
	}

	return targets
}

// mergedLadder returns each step of the ladders of entity once: one ladder in its order, several by priority and name.
func (r *Reconciler) mergedLadder(failure *v1alpha1.IncidentEntry,
	entity v1alpha1.EntitySelector) []v1alpha1.RecoveryStep {
	var (
		merged, first []v1alpha1.RecoveryStep
		seen, several bool
	)

	for _, impact := range failure.Impact {
		if impactEntity, ok := v1alpha1.ImpactEntity(failure, &impact); !ok || impactEntity != entity {
			continue
		}

		switch {
		case !seen:
			first, seen = impact.RecoveryLadder, true
		case !slices.Equal(first, impact.RecoveryLadder):
			several = true
		}

		for _, step := range impact.RecoveryLadder {
			if !slices.Contains(merged, step) {
				merged = append(merged, step)
			}
		}
	}

	if !several {
		return merged
	}

	rank := func(action string) int {
		if i := slices.Index(r.priority, action); i >= 0 {
			return i
		}

		return len(r.priority)
	}

	slices.SortStableFunc(merged, func(a, b v1alpha1.RecoveryStep) int {
		return cmp.Or(cmp.Compare(rank(a.Action), rank(b.Action)), cmp.Compare(a.Action, b.Action))
	})

	return merged
}
