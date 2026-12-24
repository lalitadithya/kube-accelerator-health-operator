package steps

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// MaxTests is the most ValidationTests that one ValidationRequest runs.
const MaxTests = 16

// fieldManager is the field manager of the applies of the remediation controller.
const fieldManager = "remediation"

// The attributes of the spans of the steps.
const (
	// actionKey is the attribute of the recovery action of a step.
	actionKey = attribute.Key("remediation.action")
	// requestKey is the attribute of the name of the request of a step.
	requestKey = attribute.Key("remediation.request")
)

// Step is one element of the ladder of an entity: a Remediate, a CoolOff, a Validate, an Escalate or a Fail.
type Step interface {
	// Execute runs the step for one pass, and returns where it stands.
	Execute(ctx context.Context) (Result, error)
	// Cancel reports whether the step can stop now: a started Remediate or Validate cannot stop until it ends.
	Cancel(ctx context.Context) (bool, error)
	// IsActive reports whether the request of the step runs: a Remediate or a Validate that started and did not end.
	IsActive(ctx context.Context) (bool, error)
}

// State is where a step stands after Execute.
type State int

// The states of a step.
const (
	// Running is a step that waits: for its request, for the end of its cool-down, or for the end of an escalation.
	Running State = iota
	// Succeeded is a step that ended with success.
	Succeeded
	// Failed is a step that ended with failure.
	Failed
)

// Result is where a step stands, the message of Remediated for it, the time to the next pass, and its requests.
type Result struct {
	// State is where the step stands.
	State State
	// Message says what a running step waits for, or why a step failed.
	Message string
	// RequeueAfter is the time to the end of a running cool-down, or zero.
	RequeueAfter time.Duration
	// Requests are the requests of a running Escalate, for the remediation section.
	Requests []incidentv1alpha1.StageRequest
}

// impactOpen reports whether an impact of the entry of the type on entity is open, for its agent to end.
func impactOpen(
	spec *incidentv1alpha1.IncidentSpec,
	entryType incidentv1alpha1.IncidentType,
	entity incidentv1alpha1.EntitySelector,
) bool {
	for _, entry := range spec.Incidents {
		if entry.Type != entryType {
			continue
		}

		for _, impact := range entry.Impact {
			impactEntity, ok := incidentv1alpha1.ImpactEntity(&entry, &impact)

			openImpact := ok && impactEntity == entity && !impact.Resolved && len(impact.ValidationTests) == 0
			if openImpact {
				return true
			}
		}
	}

	return false
}

// entityName names an entity for a message, such as "gpu GPU-0".
func entityName(entity incidentv1alpha1.EntitySelector) string {
	return entity.Kind + " " + entity.Match
}

// endSpan ends the span of a step, with the error status of a failed step: the error at err, or a Failed result.
func endSpan(span trace.Span, result *Result, err *error) {
	if *err == nil && result.State == Failed {
		span.SetStatus(codes.Error, "")
	}

	tracing.End(span, err)
}
