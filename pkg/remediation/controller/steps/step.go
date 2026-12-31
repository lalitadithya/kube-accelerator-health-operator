package steps

import (
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// impactUnresolved reports whether an impact of the entry of the type on entity is unresolved, for its agent.
func impactUnresolved(
	spec *incidentv1alpha1.IncidentSpec,
	entryType incidentv1alpha1.IncidentType,
	entity incidentv1alpha1.EntitySelector,
) bool {
	for _, entry := range spec.Incidents {
		if entry.Type != entryType {
			continue
		}

		for _, impact := range entry.Impact {
			onEntity := incidentv1alpha1.ImpactEntity(&entry, &impact) == entity

			unresolvedImpact := onEntity && !impact.Resolved && len(impact.ValidationTests) == 0
			if unresolvedImpact {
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
