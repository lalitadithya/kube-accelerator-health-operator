package steps

import (
	"context"
	"fmt"
	"slices"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Escalate is the escalation of a recovery step on the node in a device entry: the node plan does the step.
type Escalate struct {
	// Incident is the Incident whose impacts the step escalates.
	Incident *incidentv1alpha1.Incident
	// Type is the type of the entry of the plan.
	Type incidentv1alpha1.IncidentType
	// Entity is the entity that the step escalates.
	Entity incidentv1alpha1.EntitySelector
	// Action is the recovery action of the recovery step.
	Action string
	// ImpactTests are the validation tests of the impacts of the entity in the plan.
	ImpactTests []string
}

// Execute asks for the escalation of each impact of the entity that is not resolved, and waits until none is left.
func (s *Escalate) Execute(ctx context.Context) (result Result, err error) {
	_, span := tracing.Start(ctx, "remediation.escalate", actionKey.String(s.Action))
	defer endSpan(span, &result, &err)

	var requests []incidentv1alpha1.StageRequest

	for _, entry := range s.Incident.Spec.Incidents {
		if entry.Type != s.Type {
			continue
		}

		for _, impact := range entry.Impact {
			entity, ok := incidentv1alpha1.ImpactEntity(&entry, &impact)

			openOnEntity := ok && entity == s.Entity && !impact.Resolved
			if openOnEntity {
				requests = append(requests, escalationOf(&entry, &impact))
			}
		}
	}

	if len(requests) == 0 {
		return Result{State: Succeeded}, nil
	}

	return Result{
		State:    Running,
		Requests: requests,
		Message: fmt.Sprintf(
			"Escalate: waiting for the impacts of %s to resolve, after their escalation for the recovery step %s on the node",
			entityName(s.Entity),
			s.Action,
		),
	}, nil
}

// Escalated reports whether the remediation section records an escalation of an impact of the entity, at its count.
func (s *Escalate) Escalated() bool {
	remediation := s.Incident.Status.Remediation
	if remediation == nil {
		return false
	}

	for _, entry := range s.Incident.Spec.Incidents {
		if entry.Type != s.Type {
			continue
		}

		for _, impact := range entry.Impact {
			entity, ok := incidentv1alpha1.ImpactEntity(&entry, &impact)
			onEntity := ok && entity == s.Entity

			if onEntity && slices.Contains(remediation.Requests, escalationOf(&entry, &impact)) {
				return true
			}
		}
	}

	return false
}

// escalationOf returns the Escalation request of impact in entry, with the reopen count of the impact.
func escalationOf(
	entry *incidentv1alpha1.IncidentEntry,
	impact *incidentv1alpha1.Impact,
) incidentv1alpha1.StageRequest {
	return incidentv1alpha1.StageRequest{
		Type:         incidentv1alpha1.StageRequestEscalation,
		IncidentType: entry.Type,
		Agent:        impact.Agent,
		Entity:       impact.Entity,
		Reason:       impact.Reason,
		ReopenCount:  impact.ReopenCount,
	}
}

// Cancel reports that an Escalate starts no request of its own, so it can stop at any time.
func (s *Escalate) Cancel(context.Context) (bool, error) {
	return true, nil
}

// IsActive reports that an Escalate is never active: it waits for no request of its own.
func (s *Escalate) IsActive(context.Context) (bool, error) {
	return false, nil
}
