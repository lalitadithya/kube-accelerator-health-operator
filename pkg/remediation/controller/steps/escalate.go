package steps

import (
	"context"
	"fmt"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Escalate is the hand-off of a rung that acts on the node in a device failure: the node plan does the rung.
type Escalate struct {
	// Incident is the Incident whose failure the step escalates.
	Incident *v1alpha1.Incident
	// Type is the type of the failure of the plan.
	Type v1alpha1.IncidentType
	// Entity is the entity of the failure.
	Entity v1alpha1.EntitySelector
	// Action is the recovery action of the rung.
	Action string
	// ImpactTests are the validation tests of the impacts of the entity in the plan.
	ImpactTests []string
}

// Execute asks for the escalation of each impact of the entity that is not resolved, and waits until none is left.
func (s *Escalate) Execute(ctx context.Context) (result Result, err error) {
	_, span := tracing.Start(ctx, "remediation.escalate", actionKey.String(s.Action))
	defer endSpan(span, &result, &err)

	var requests []v1alpha1.StageRequest

	for _, entry := range s.Incident.Spec.Incidents {
		if entry.Type != s.Type {
			continue
		}

		for _, impact := range entry.Impact {
			if entity, ok := v1alpha1.ImpactEntity(&entry, &impact); ok && entity == s.Entity && !impact.Resolved {
				requests = append(requests, v1alpha1.StageRequest{Type: v1alpha1.StageRequestEscalation,
					IncidentType: entry.Type, Agent: impact.Agent, Entity: impact.Entity, Reason: impact.Reason})
			}
		}
	}

	if len(requests) == 0 {
		return Result{State: Succeeded}, nil
	}

	return Result{State: Running, Requests: requests, Message: fmt.Sprintf("Escalate: waiting for the failure of "+
		"%s to resolve, after its escalation for the recovery step %s on the node", entityName(s.Entity),
		s.Action)}, nil
}

// Cancel reports that an Escalate starts no request of its own, so it can stop at any time.
func (s *Escalate) Cancel(context.Context) (bool, error) {
	return true, nil
}

// IsActive reports that an Escalate is never active: it waits for no request of its own.
func (s *Escalate) IsActive(context.Context) (bool, error) {
	return false, nil
}
