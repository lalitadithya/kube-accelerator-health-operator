package controller

import (
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller/steps"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
)

// maxSteps is the most recovery steps of the merged ladder of an entity: the limit of the ladder of one report.
const maxSteps = 16

// scopes are the scopes of the recovery steps, from the narrowest to the widest.
var scopes = []incidentv1alpha1.ScopeType{
	incidentv1alpha1.ScopeDevice,
	incidentv1alpha1.ScopeNode,
	incidentv1alpha1.ScopeNodeGroup,
}

// ladder is one entity of a plan with the steps of its merged recovery ladder, in order.
type ladder struct {
	// entity is the entity of the ladder.
	entity incidentv1alpha1.EntitySelector
	// steps are a Remediate, a CoolOff and a Validate for each recovery step, up to an Escalate or a Fail.
	steps []steps.Step
}

// calculateLadders returns the ladder of each entity of plan, in the order of the plan, or none for no plan.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.candidate
func (r *Reconciler) calculateLadders(
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.RemediationPlan,
) []ladder {
	if plan == nil {
		return nil
	}

	ladders := make([]ladder, 0, len(plan.Targets))

	for _, planned := range plan.Targets {
		ladders = append(ladders, ladder{entity: planned.Entity, steps: r.ladderSteps(incident, plan, &planned)})
	}

	return ladders
}

// ladderSteps returns the steps of planned: three for each recovery step, up to an Escalate or a Fail after them.
// NVSentinel: fault-remediation/pkg/common/equivalence_groups.go: GetGroupConfigForEvent
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: targetOf
func (r *Reconciler) ladderSteps(
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.RemediationPlan,
	planned *incidentv1alpha1.RemediationTarget,
) []steps.Step {
	nodeName := incidentv1alpha1.NodeName(&incident.Spec)
	entityName := planned.Entity.Kind + " " + planned.Entity.Match
	nodeEntity := incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: nodeName}

	entityKind := planned.Entity.Kind
	nodeOrGroup := entityKind == incidentv1alpha1.EntityKindNode || entityKind == incidentv1alpha1.EntityKindNodeGroup
	otherNodeOrGroup := nodeOrGroup && planned.Entity != nodeEntity

	switch {
	case otherNodeOrGroup:
		return []steps.Step{&steps.Fail{Message: fmt.Sprintf("%s is not node %s or a device of it", entityName, nodeName)}}
	case len(planned.RecoveryLadder) == 0:
		return []steps.Step{&steps.Fail{Message: entityName + " has no first recovery action"}}
	case len(planned.RecoveryLadder) > maxSteps:
		message := fmt.Sprintf(
			"The recovery ladders of the impacts of %s have %d steps together, and a ladder has at most %d",
			entityName,
			len(planned.RecoveryLadder),
			maxSteps,
		)

		return []steps.Step{&steps.Fail{Message: message}}
	}

	widest := slices.Index(scopes, scopeOf(plan.Type))
	tests := testsOf(plan, planned)

	var ladderSteps []steps.Step

	for _, recoveryStep := range planned.RecoveryLadder {
		switch stepWidth := slices.Index(scopes, recoveryStep.Scope); {
		case stepWidth < 0:
			message := fmt.Sprintf(
				"The recovery step %s of %s has the scope %q, which is not %s, %s or %s",
				recoveryStep.Action,
				entityName,
				recoveryStep.Scope,
				incidentv1alpha1.ScopeDevice,
				incidentv1alpha1.ScopeNode,
				incidentv1alpha1.ScopeNodeGroup,
			)

			return append(ladderSteps, &steps.Fail{Message: message})
		case stepWidth > widest:
			return append(ladderSteps, widerStep(incident, plan.Type, planned, recoveryStep))
		}

		requestName := remediationrequests.RequestName(nodeName, planned.Entity, recoveryStep.Action)
		if errs := validation.IsDNS1123Subdomain(requestName); len(errs) > 0 {
			message := fmt.Sprintf(
				"The action %s of %s gives no valid request name: %s",
				recoveryStep.Action,
				entityName,
				strings.Join(errs, ", "),
			)

			return append(ladderSteps, &steps.Fail{Message: message})
		}

		ladderSteps = append(
			ladderSteps,
			&steps.Remediate{
				Client:     r.client,
				Requests:   r.remediationRequests,
				Incident:   incident,
				Entity:     planned.Entity,
				Action:     recoveryStep.Action,
				Name:       requestName,
				Parameters: plan.Parameters,
			},
			&steps.CoolOff{
				Client:   r.client,
				Clock:    r.clock,
				CoolDown: r.coolDown,
				Incident: incident,
				Type:     plan.Type,
				Entity:   planned.Entity,
				Name:     requestName,
			},
			&steps.Validate{
				Client:   r.client,
				Requests: r.validationRequests,
				Incident: incident,
				Type:     plan.Type,
				Entity:   planned.Entity,
				Name:     requestName,
				Tests:    tests,
			},
		)
	}

	return ladderSteps
}

// widerStep returns the step of a recovery step wider than an entry of the type: an Escalate on the node, else a Fail.
func widerStep(
	incident *incidentv1alpha1.Incident,
	entryType incidentv1alpha1.IncidentType,
	planned *incidentv1alpha1.RemediationTarget,
	recoveryStep incidentv1alpha1.RecoveryStep,
) steps.Step {
	if recoveryStep.Scope == incidentv1alpha1.ScopeNode {
		return &steps.Escalate{
			Incident:    incident,
			Type:        entryType,
			Entity:      planned.Entity,
			Action:      recoveryStep.Action,
			ImpactTests: planned.Tests,
		}
	}

	return &steps.Fail{
		Message: fmt.Sprintf(
			"The recovery step %s of %s %s acts on the scope %s, which is wider than the entry %s: "+
				"the remediation does not support node groups",
			recoveryStep.Action,
			planned.Entity.Kind,
			planned.Entity.Match,
			recoveryStep.Scope,
			entryType,
		),
	}
}

// scopeOf returns the scope of an entry of the type: a device, a node or a node group.
func scopeOf(entryType incidentv1alpha1.IncidentType) incidentv1alpha1.ScopeType {
	switch entryType {
	case incidentv1alpha1.IncidentTypeDeviceFailed, incidentv1alpha1.IncidentTypeDeviceDegraded:
		return incidentv1alpha1.ScopeDevice
	case incidentv1alpha1.IncidentTypeNodeFailed, incidentv1alpha1.IncidentTypeNodeDegraded:
		return incidentv1alpha1.ScopeNode
	case incidentv1alpha1.IncidentTypeNodeGroupFailed, incidentv1alpha1.IncidentTypeNodeGroupDegraded:
		return incidentv1alpha1.ScopeNodeGroup
	}

	return ""
}

// testsOf returns the tests of the ValidationRequests of planned: the tests of the rule, then its own, each once.
func testsOf(plan *incidentv1alpha1.RemediationPlan, planned *incidentv1alpha1.RemediationTarget) []string {
	tests := slices.Clone(plan.Tests)

	for _, test := range planned.Tests {
		if !slices.Contains(tests, test) {
			tests = append(tests, test)
		}
	}

	return tests
}
