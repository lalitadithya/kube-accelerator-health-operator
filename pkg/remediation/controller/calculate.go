package controller

import (
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller/steps"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
)

// scopes are the scopes of the recovery steps, from the narrowest to the widest.
var scopes = []v1alpha1.ScopeType{v1alpha1.ScopeDevice, v1alpha1.ScopeNode, v1alpha1.ScopeNodeGroup}

// ladder is the array of one entity of a plan: the steps of its merged ladder, in order.
type ladder struct {
	// entity is the entity of the ladder.
	entity v1alpha1.EntitySelector
	// steps are a Remediate, a CoolOff and a Validate for each rung, up to an Escalate or a Fail, or one Fail.
	steps []steps.Step
}

// calculateSteps returns the ladder of each entity of plan, in the order of the plan.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.candidate
func (r *Reconciler) calculateSteps(incident *v1alpha1.Incident, plan *v1alpha1.RemediationPlan) []ladder {
	ladders := make([]ladder, 0, len(plan.Targets))

	for _, planned := range plan.Targets {
		ladders = append(ladders, ladder{entity: planned.Entity, steps: r.ladderSteps(incident, plan, &planned)})
	}

	return ladders
}

// ladderSteps returns the steps of planned: three for each rung, up to an Escalate or a Fail at a wider rung.
// NVSentinel: fault-remediation/pkg/common/equivalence_groups.go: GetGroupConfigForEvent
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: targetOf
func (r *Reconciler) ladderSteps(incident *v1alpha1.Incident, plan *v1alpha1.RemediationPlan,
	planned *v1alpha1.RemediationTarget) []steps.Step {
	node := v1alpha1.NodeName(&incident.Spec)
	name := planned.Entity.Kind + " " + planned.Entity.Match
	onNode := v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}

	switch kind := planned.Entity.Kind; {
	case (kind == v1alpha1.EntityKindNode || kind == v1alpha1.EntityKindNodeGroup) && planned.Entity != onNode:
		return []steps.Step{&steps.Fail{Message: fmt.Sprintf("%s is not node %s or a device of it", name, node)}}
	case len(planned.Ladder) == 0:
		return []steps.Step{&steps.Fail{Message: name + " has no first recovery action"}}
	}

	widest := slices.Index(scopes, scopeOf(plan.Type))
	tests := testsOf(plan, planned)

	var array []steps.Step

	for _, rung := range planned.Ladder {
		switch width := slices.Index(scopes, rung.Scope); {
		case width < 0:
			return []steps.Step{&steps.Fail{Message: fmt.Sprintf("The recovery step %s of %s has the scope %q, "+
				"which is not %s, %s or %s", rung.Action, name, rung.Scope, v1alpha1.ScopeDevice, v1alpha1.ScopeNode,
				v1alpha1.ScopeNodeGroup)}}
		case width > widest:
			return append(array, widerStep(incident, plan.Type, planned, rung))
		}

		request := remediationrequests.RequestName(node, planned.Entity, rung.Action)
		if errs := validation.IsDNS1123Subdomain(request); len(errs) > 0 {
			return []steps.Step{&steps.Fail{Message: fmt.Sprintf("The action %s of %s gives no valid request "+
				"name: %s", rung.Action, name, strings.Join(errs, ", "))}}
		}

		array = append(array,
			&steps.Remediate{Client: r.client, Requests: r.remediationRequests, Incident: incident,
				Entity: planned.Entity, Action: rung.Action, Name: request, Parameters: plan.Parameters},
			&steps.CoolOff{Client: r.client, Clock: r.clock, CoolDown: r.coolDown, Incident: incident,
				Type: plan.Type, Entity: planned.Entity, Name: request},
			&steps.Validate{Client: r.client, Requests: r.validationRequests, Incident: incident, Type: plan.Type,
				Entity: planned.Entity, Name: request, Tests: tests})
	}

	return array
}

// widerStep returns the step of a rung wider than the failure of the type: an Escalate on the node, else a Fail.
func widerStep(incident *v1alpha1.Incident, failureType v1alpha1.IncidentType, planned *v1alpha1.RemediationTarget,
	rung v1alpha1.RecoveryStep) steps.Step {
	if rung.Scope == v1alpha1.ScopeNode {
		return &steps.Escalate{Incident: incident, Type: failureType, Entity: planned.Entity, Action: rung.Action,
			ImpactTests: planned.Tests}
	}

	return &steps.Fail{Message: fmt.Sprintf("The recovery step %s of %s %s acts on the scope %s, which is wider than "+
		"the failure %s: the remediation does not support node groups", rung.Action, planned.Entity.Kind,
		planned.Entity.Match, rung.Scope, failureType)}
}

// scopeOf returns the scope of a failure of the type: a device, a node or a node group.
func scopeOf(failureType v1alpha1.IncidentType) v1alpha1.ScopeType {
	switch failureType {
	case v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded:
		return v1alpha1.ScopeDevice
	case v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded:
		return v1alpha1.ScopeNode
	case v1alpha1.IncidentTypeNodeGroupFailed, v1alpha1.IncidentTypeNodeGroupDegraded:
		return v1alpha1.ScopeNodeGroup
	}

	return ""
}

// testsOf returns the tests of the ValidationRequests of planned: the tests of the rule, then its own, each once.
func testsOf(plan *v1alpha1.RemediationPlan, planned *v1alpha1.RemediationTarget) []string {
	tests := slices.Clone(plan.Tests)

	for _, test := range planned.Tests {
		if !slices.Contains(tests, test) {
			tests = append(tests, test)
		}
	}

	return tests
}
