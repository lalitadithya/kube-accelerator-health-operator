package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// target is the first step of the recovery ladder of one impact: the entity that it acts on, and its requests.
type target struct {
	// entity is the entity that the step acts on: the node, or a device of the node.
	entity v1alpha1.EntitySelector
	// action is the recovery action of the step.
	action string
	// name is the name of the RemediationRequest of the step.
	name string
	// validation is the name of the ValidationRequest of the step.
	validation string
	// request is the RemediationRequest of the step, or nil when step 1 creates it.
	request *v1alpha1.RemediationRequest
	// problem says why the step cannot run, or is empty.
	problem string
}

// targetsOf returns a target for each entity of plan, the node first, with its RemediationRequest when it exists.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.candidate
func (r *Reconciler) targetsOf(ctx context.Context, incident *v1alpha1.Incident,
	plan *v1alpha1.RemediationPlan) ([]target, error) {
	if len(plan.Entities) == 0 {
		return []target{{problem: "The failure of the plan names no impacted entity"}}, nil
	}

	targets := make([]target, 0, len(plan.Entities))

	for _, entity := range plan.Entities {
		t := newTarget(&incident.Spec, incident.Name, entity)

		if slices.ContainsFunc(targets, func(other target) bool { return other.name == t.name }) {
			continue
		}

		if t.problem == "" {
			request, err := r.remediationRequests.Get(ctx, incident, t.name)
			if err != nil {
				return nil, err
			}

			t.request = request
		}

		targets = append(targets, t)
	}

	slices.SortStableFunc(targets, nodeFirst)

	return targets, nil
}

// newTarget returns the target of entity on node: the first step of its impact in spec, its names, or its problem.
func newTarget(spec *v1alpha1.IncidentSpec, node string, entity v1alpha1.PlannedEntity) target {
	selector := entity.Selector

	impact, found := impactOf(spec, entity)
	if !found {
		return target{problem: fmt.Sprintf("The failure %s has no impact on %s %s at the place %d", entity.Type,
			selector.Kind, selector.Match, entity.Index)}
	}

	acted, action, problem := firstStepOf(impact, node)
	name := RemediationRequestName(node, selector, int(entity.Index), action)

	if errs := validation.IsDNS1123Subdomain(name); problem == "" && len(errs) > 0 {
		problem = fmt.Sprintf("The action %s of %s %s gives no valid request name: %s", action, selector.Kind,
			selector.Match, strings.Join(errs, ", "))
	}

	return target{entity: acted, action: action, name: name, problem: problem,
		validation: ValidationRequestName(node, selector, int(entity.Index))}
}

// impactOf returns the impact of spec at the place of entity in the impact list of its failure, when it names entity.
func impactOf(spec *v1alpha1.IncidentSpec, entity v1alpha1.PlannedEntity) (v1alpha1.Impact, bool) {
	for _, failure := range spec.Incidents {
		if failure.Type == entity.Type && int(entity.Index) < len(failure.Impact) &&
			failure.Impact[entity.Index].Selector == entity.Selector {
			return failure.Impact[entity.Index], true
		}
	}

	return v1alpha1.Impact{}, false
}

// firstStepOf returns the entity and the action of the first step of the ladder of impact, or why it cannot run.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.qualifyingFault
func firstStepOf(impact v1alpha1.Impact, node string) (v1alpha1.EntitySelector, string, string) {
	onNode := v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}
	selector := impact.Selector

	if len(impact.RecoveryLadder) == 0 || impact.RecoveryLadder[0].Action == "" {
		return v1alpha1.EntitySelector{}, "", fmt.Sprintf("%s %s has no first recovery action", selector.Kind,
			selector.Match)
	}

	step := impact.RecoveryLadder[0]

	switch {
	case selector == onNode:
		return onNode, step.Action, ""
	case selector.Kind == v1alpha1.EntityKindNode || selector.Kind == v1alpha1.EntityKindNodeGroup:
		return v1alpha1.EntitySelector{}, "", fmt.Sprintf("%s %s is not node %s or a device of it", selector.Kind,
			selector.Match, node)
	case step.Scope == v1alpha1.ScopeDevice:
		return selector, step.Action, ""
	case step.Scope == v1alpha1.ScopeNode || step.Scope == "":
		return onNode, step.Action, ""
	default:
		return v1alpha1.EntitySelector{}, "", fmt.Sprintf("The first recovery step of %s %s has the scope %s: only "+
			"the scopes %s and %s are remediated yet", selector.Kind, selector.Match, step.Scope, v1alpha1.ScopeNode,
			v1alpha1.ScopeDevice)
	}
}

// failureOpen reports whether an open failure of spec impacts entity, or has a first recovery step that acts on it.
func failureOpen(spec *v1alpha1.IncidentSpec, node string, entity v1alpha1.EntitySelector) bool {
	for _, entry := range spec.Incidents {
		if entry.Status == metav1.ConditionFalse {
			continue
		}

		for _, impact := range entry.Impact {
			if acted, _, _ := firstStepOf(impact, node); impact.Selector == entity || acted == entity {
				return true
			}
		}
	}

	return false
}

// validationTarget returns the target of the ValidationRequest of entity: node, or the device of node.
func validationTarget(node string, entity v1alpha1.EntitySelector) v1alpha1.ValidationTarget {
	if entity.Kind == v1alpha1.EntityKindNode {
		return v1alpha1.ValidationTarget{Name: node}
	}

	return v1alpha1.ValidationTarget{Name: node, Device: &entity}
}

// nodeFirst orders a target on the node before the targets on its devices.
func nodeFirst(a, b target) int {
	switch {
	case a.entity.Kind == b.entity.Kind:
		return 0
	case a.entity.Kind == v1alpha1.EntityKindNode:
		return -1
	case b.entity.Kind == v1alpha1.EntityKindNode:
		return 1
	default:
		return 0
	}
}

// entities names the entities of targets for a message, such as "Node node-1, GPU gpu-0".
func entities(targets []target) string {
	selectors := make([]v1alpha1.EntitySelector, 0, len(targets))
	for _, t := range targets {
		selectors = append(selectors, t.entity)
	}

	return stage.DeviceNames(selectors)
}
