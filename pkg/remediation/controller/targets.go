package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// target is the first step of the merged ladder of one entity of a plan: the entity that it acts on, and its requests.
type target struct {
	// planned are the entities of the plan whose impacts the step remediates: more than one share a request.
	planned []v1alpha1.EntitySelector
	// entity is the entity that the step acts on: the node, or a device of the node.
	entity v1alpha1.EntitySelector
	// action is the recovery action of the step.
	action string
	// name is the name of the RemediationRequest and of the ValidationRequest of the step.
	name string
	// request is the RemediationRequest of the step, or nil when step 1 creates it.
	request *v1alpha1.RemediationRequest
	// problem says why the step cannot run, or is empty.
	problem string
}

// targetsOf returns a target for each entity of plan, once for each request name, the node first, with its request.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.candidate
func (r *Reconciler) targetsOf(ctx context.Context, incident *v1alpha1.Incident,
	plan *v1alpha1.RemediationPlan) ([]target, error) {
	if len(plan.Targets) == 0 {
		return []target{{problem: "The failure of the plan names no impacted entity"}}, nil
	}

	targets := make([]target, 0, len(plan.Targets))

	for i := range plan.Targets {
		t := newTarget(v1alpha1.NodeName(&incident.Spec), &plan.Targets[i])

		shared := slices.IndexFunc(targets, func(other target) bool { return t.problem == "" && other.name == t.name })
		if shared >= 0 {
			targets[shared].planned = append(targets[shared].planned, t.planned...)

			continue
		}

		if t.problem == "" {
			request, err := r.remediationRequests.Get(ctx, incident, t.name)

			switch {
			case errors.Is(err, kubeclient.ErrOtherOwner):
				t.problem = "Cannot remediate " + t.entity.Kind + " " + t.entity.Match + ": " + err.Error()
			case err != nil:
				return nil, fmt.Errorf("failed to find the request of %s %s: %w", t.entity.Kind, t.entity.Match, err)
			}

			t.request = request
		}

		targets = append(targets, t)
	}

	slices.SortStableFunc(targets, nodeFirst)

	return targets, nil
}

// newTarget returns the target of planned on node: the first step of its ladder, its request name, or its problem.
// NVSentinel: fault-remediation/pkg/common/equivalence_groups.go: GetGroupConfigForEvent
func newTarget(node string, planned *v1alpha1.RemediationTarget) target {
	t := target{planned: []v1alpha1.EntitySelector{planned.Entity}}

	if len(planned.Ladder) == 0 {
		t.problem = fmt.Sprintf("%s %s has no first recovery action", planned.Entity.Kind, planned.Entity.Match)

		return t
	}

	t.action = planned.Ladder[0].Action
	if t.entity, t.problem = actedEntity(node, planned.Entity, planned.Ladder[0]); t.problem != "" {
		return t
	}

	t.name = remediationrequests.RequestName(node, t.entity, t.action)
	if errs := validation.IsDNS1123Subdomain(t.name); len(errs) > 0 {
		t.problem = fmt.Sprintf("The action %s of %s %s gives no valid request name: %s", t.action, t.entity.Kind,
			t.entity.Match, strings.Join(errs, ", "))
	}

	return t
}

// actedEntity returns the entity that step acts on for the planned entity of node, or why the step cannot run.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: targetOf
func actedEntity(node string, planned v1alpha1.EntitySelector,
	step v1alpha1.RecoveryStep) (v1alpha1.EntitySelector, string) {
	onNode := v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}

	switch {
	case planned == onNode:
		return onNode, ""
	case planned.Kind == v1alpha1.EntityKindNode || planned.Kind == v1alpha1.EntityKindNodeGroup:
		return v1alpha1.EntitySelector{}, fmt.Sprintf("%s %s is not node %s or a device of it", planned.Kind,
			planned.Match, node)
	case step.Scope == v1alpha1.ScopeDevice:
		return planned, ""
	case step.Scope == v1alpha1.ScopeNode:
		return onNode, ""
	default:
		return v1alpha1.EntitySelector{}, fmt.Sprintf("The first recovery step of %s %s has the scope %s: only the "+
			"scopes %s and %s are remediated yet", planned.Kind, planned.Match, step.Scope, v1alpha1.ScopeNode,
			v1alpha1.ScopeDevice)
	}
}

// failureOpen reports whether an impact of the entry of the type on the planned entity is open, for its agent to end.
func failureOpen(spec *v1alpha1.IncidentSpec, entryType v1alpha1.IncidentType, planned v1alpha1.EntitySelector) bool {
	for i := range spec.Incidents {
		entry := &spec.Incidents[i]
		if entry.Type != entryType {
			continue
		}

		for j := range entry.Impact {
			impact := &entry.Impact[j]

			entity, ok := v1alpha1.ImpactEntity(entry, impact)
			if ok && entity == planned && !impact.Resolved && !impact.AutoResolveOnValidation {
				return true
			}
		}
	}

	return false
}

// testsOf returns the tests of the ValidationRequest of t: the tests of the rule, then those of its planned entities.
func testsOf(plan *v1alpha1.RemediationPlan, t target) []string {
	tests := slices.Clone(plan.Tests)

	for _, planned := range plan.Targets {
		if !slices.Contains(t.planned, planned.Entity) {
			continue
		}

		for _, test := range planned.Tests {
			if !slices.Contains(tests, test) {
				tests = append(tests, test)
			}
		}
	}

	return tests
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

// entities names the entities of targets for a message, such as "Node node-1, gpu gpu-0".
func entities(targets []target) string {
	selectors := make([]v1alpha1.EntitySelector, 0, len(targets))
	for _, t := range targets {
		selectors = append(selectors, t.entity)
	}

	return stage.DeviceNames(selectors)
}
