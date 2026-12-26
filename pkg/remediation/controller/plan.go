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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// plan returns the plan of apply, and the policy of the rule of a new plan: nil with no new work, else the stored plan.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.decideCandidates
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.getTestsForHealthEvent
func (r *Reconciler) plan(
	ctx context.Context,
	spec *incidentv1alpha1.IncidentSpec,
	oldPlan *incidentv1alpha1.RemediationPlan,
	generationChanged bool,
	newWork bool,
) (plan *incidentv1alpha1.RemediationPlan, policy string, enabled bool, err error) {
	logger := klog.FromContext(ctx)

	switch {
	case !newWork:
		return nil, "", true, nil
	case !generationChanged:
		return oldPlan, "", true, nil
	}

	entry := stage.SelectedEntry(spec)
	if entry == nil {
		return nil, "", true, nil
	}

	nodeName := incidentv1alpha1.NodeName(spec)

	node := &corev1.Node{}
	if err = r.client.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return nil, "", false, fmt.Errorf("failed to read node %s from the cache: %w", nodeName, err)
	}

	rule, err := pipelinepolicy.Decide(ctx, r.policies, pipelinepolicy.Remediation, entry, node)
	if err != nil {
		return nil, "", false, fmt.Errorf("failed to evaluate the remediation rules: %w", err)
	}

	if rule.Section == nil || !rule.Section.Enabled {
		logger.V(2).Info("No rule turns the remediation on", "node", nodeName, "entryType", entry.Type)

		return nil, "", false, nil
	}

	revalidation, err := pipelinepolicy.Decide(ctx, r.policies, pipelinepolicy.Revalidation, entry, node)
	if err != nil {
		return nil, "", false, fmt.Errorf("failed to evaluate the revalidation rules: %w", err)
	}

	plan = &incidentv1alpha1.RemediationPlan{
		Type:       entry.Type,
		Targets:    r.plannedTargets(spec),
		Parameters: maps.Clone(rule.Section.Parameters),
		Tests:      revalidationTests(revalidation.Section),
	}

	logger.V(2).Info("Planned the remediation",
		"node", nodeName,
		"entryType", entry.Type,
		"policy", rule.Policy,
		"targets", len(plan.Targets),
		"parameters", plan.Parameters,
		"tests", plan.Tests)

	return plan, rule.Policy, true, nil
}

// revalidationTests returns the names of the tests of the revalidation section of the winner, or none when it is off.
func revalidationTests(section *incidentv1alpha1.RevalidationSection) []string {
	if section == nil || !section.Enabled {
		return nil
	}

	var tests []string

	for _, test := range section.Tests {
		tests = append(tests, test.Name)
	}

	return tests
}

// plannedTargets returns a target for each entity of the selected entry of spec, resolved or not, in impact order.
func (r *Reconciler) plannedTargets(spec *incidentv1alpha1.IncidentSpec) []incidentv1alpha1.RemediationTarget {
	entry := stage.SelectedEntry(spec)

	var targets []incidentv1alpha1.RemediationTarget

	for _, impact := range entry.Impact {
		entity, ok := incidentv1alpha1.ImpactEntity(entry, &impact)
		if !ok {
			continue
		}

		targetIndex := slices.IndexFunc(targets, func(target incidentv1alpha1.RemediationTarget) bool {
			return target.Entity == entity
		})
		if targetIndex < 0 {
			target := incidentv1alpha1.RemediationTarget{
				Entity:         entity,
				RecoveryLadder: r.mergedLadder(entry, entity),
				Occurrence:     occurrence(spec, entity),
			}
			targets = append(targets, target)
			targetIndex = len(targets) - 1
		}

		for _, test := range impact.ValidationTests {
			if !slices.Contains(targets[targetIndex].Tests, test) {
				targets[targetIndex].Tests = append(targets[targetIndex].Tests, test)
			}
		}
	}

	return targets
}

// occurrence returns how many times the impacts of entity in spec opened: one for each impact and for each reopen.
func occurrence(spec *incidentv1alpha1.IncidentSpec, entity incidentv1alpha1.EntitySelector) int32 {
	var opens int32

	for _, entry := range spec.Incidents {
		for _, impact := range entry.Impact {
			impactEntity, ok := incidentv1alpha1.ImpactEntity(&entry, &impact)
			if ok && impactEntity == entity {
				opens += impact.ReopenCount + 1
			}
		}
	}

	return opens
}

// mergedLadder returns each step of the ladders of entity once: one ladder in its order, several by scope and priority.
func (r *Reconciler) mergedLadder(
	entry *incidentv1alpha1.IncidentEntry,
	entity incidentv1alpha1.EntitySelector,
) []incidentv1alpha1.RecoveryStep {
	var (
		merged, firstLadder        []incidentv1alpha1.RecoveryStep
		ladderSeen, severalLadders bool
	)

	for _, impact := range entry.Impact {
		if impactEntity, ok := incidentv1alpha1.ImpactEntity(entry, &impact); !ok || impactEntity != entity {
			continue
		}

		switch {
		case !ladderSeen:
			firstLadder, ladderSeen = impact.RecoveryLadder, true
		case !slices.Equal(firstLadder, impact.RecoveryLadder):
			severalLadders = true
		}

		for _, step := range impact.RecoveryLadder {
			if !slices.Contains(merged, step) {
				merged = append(merged, step)
			}
		}
	}

	if !severalLadders {
		return merged
	}

	slices.SortStableFunc(merged, func(step, otherStep incidentv1alpha1.RecoveryStep) int {
		return cmp.Or(
			cmp.Compare(slices.Index(scopes, step.Scope), slices.Index(scopes, otherStep.Scope)),
			cmp.Compare(r.actionRank(step.Action), r.actionRank(otherStep.Action)),
			cmp.Compare(step.Action, otherStep.Action),
		)
	})

	return merged
}

// actionRank returns the place of action in the priority list, or the length of the list for an action that it lacks.
func (r *Reconciler) actionRank(action string) int {
	if place := slices.Index(r.priority, action); place >= 0 {
		return place
	}

	return len(r.priority)
}
