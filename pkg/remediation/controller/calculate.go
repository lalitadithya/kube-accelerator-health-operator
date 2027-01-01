package controller

import (
	"fmt"
	"slices"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller/steps"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
)

// scopes are the scopes of the recovery steps, from the narrowest to the widest.
var scopes = []incidentv1alpha1.ScopeType{
	incidentv1alpha1.ScopeDevice,
	incidentv1alpha1.ScopeNode,
	incidentv1alpha1.ScopeNodeGroup,
}

// calculateLadders returns the ladder of each entity of plan, in the order of the plan, or none for no plan.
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

// ladderSteps returns the steps of planned: three for each recovery step, up to an Escalate after them, or one Fail.
// NVSentinel: fault-remediation/pkg/common/equivalence_groups.go: GetGroupConfigForEvent
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: targetOf
func (r *Reconciler) ladderSteps(
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.RemediationPlan,
	planned *incidentv1alpha1.RemediationTarget,
) []steps.Step {
	if len(planned.RecoveryLadder) > maxSteps {
		message := fmt.Sprintf(
			"The recovery ladders of the impacts of %s %s have %d steps together, and a ladder has at most %d",
			planned.Entity.Kind,
			planned.Entity.Match,
			len(planned.RecoveryLadder),
			maxSteps,
		)

		return []steps.Step{&steps.Fail{Message: message}}
	}

	nodeName := incident.Spec.NodeMeta.Name
	widest := slices.Index(scopes, scopeOf(plan.Type))
	tests := testsOf(plan, planned)

	var ladderSteps []steps.Step

	for _, recoveryStep := range planned.RecoveryLadder {
		if slices.Index(scopes, recoveryStep.Scope) > widest {
			return append(ladderSteps, &steps.Escalate{
				Incident:    incident,
				Type:        plan.Type,
				Entity:      planned.Entity,
				Action:      recoveryStep.Action,
				ImpactTests: planned.Tests,
			})
		}

		requestName := remediationrequests.RequestName(nodeName, planned.Entity, recoveryStep.Action, planned.Revision)
		ladderSteps = append(
			ladderSteps,
			&steps.Remediate{
				Client:     r.client,
				APIReader:  r.apiReader,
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
				Client:    r.client,
				APIReader: r.apiReader,
				Incident:  incident,
				Type:      plan.Type,
				Entity:    planned.Entity,
				Name:      requestName,
				Tests:     tests,
			},
		)
	}

	return ladderSteps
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
