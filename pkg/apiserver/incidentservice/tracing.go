package incidentservice

// This file is the span of a write of an Incident. The write puts the context of its span into the annotation of the
// Incident. The passes of the stages then continue its trace (see package tracing).

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// WriteSpanName is the name of the span of a write of an Incident. The root sampler of the apiserver always samples
// it (see tracing.RootSampler).
const WriteSpanName = "incidentservice.write"

// tracerName is the name of the tracer of the service.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentservice"

// noTracer starts spans that record nothing, and that keep the span context of their parent.
var noTracer = noop.NewTracerProvider().Tracer(tracerName)

// Option sets an option of an IncidentService.
type Option func(*IncidentService)

// WithTracerProvider sets the tracer provider of the spans of the writes. With no provider, a write starts no span,
// and removes the annotation from the Incident.
func WithTracerProvider(provider trace.TracerProvider) Option {
	return func(s *IncidentService) {
		s.tracer = provider.Tracer(tracerName)
	}
}

// writeChange describes the change of a write in the attributes of its span.
type writeChange struct {
	created                bool
	kept, dropped, impacts int
}

// traced runs write, the create or the update of incident, in the span of the write. A sampled Report span is the
// parent of the span. Else the span starts a new trace, with a link to the Report span: the root sampler of the
// apiserver always samples a write, so each change of an Incident has a trace.
//
// The span also links to the context of the change before, which the annotation holds. Thus the traces of an Incident
// form a chain. traced puts the context of the span into the annotation of incident before the write, so the write
// costs no other request.
func (s *IncidentService) traced(ctx context.Context, incident *v1alpha1.Incident, change writeChange,
	write func(context.Context) error) error {
	options := []trace.SpanStartOption{trace.WithAttributes(
		attribute.String("k8s.node.name", incident.Name),
		attribute.Bool("incident.created", change.created),
		attribute.Int("incident.kept", change.kept),
		attribute.Int("incident.dropped", change.dropped),
		attribute.Int("incident.changed_impacts", change.impacts))}

	if before := tracing.SpanContextOf(incident); before.IsValid() {
		options = append(options, trace.WithLinks(trace.Link{SpanContext: before}))
	}

	if report := trace.SpanContextFromContext(ctx); !report.IsSampled() {
		options = append(options, trace.WithNewRoot())

		if report.IsValid() {
			options = append(options, trace.WithLinks(trace.Link{SpanContext: report}))
		}
	}

	ctx, span := s.tracer.Start(ctx, WriteSpanName, options...)
	defer span.End()

	tracing.SetAnnotation(ctx, incident)

	if err := write(ctx); err != nil {
		span.SetStatus(codes.Error, err.Error())

		return err
	}

	span.SetAttributes(attribute.Int64("incident.generation", incident.Generation))

	return nil
}
